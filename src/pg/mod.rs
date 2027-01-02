//! PostgreSQL wire frontend. One connection is one [`IndexedSession`]. `BEGIN` / `COMMIT` /
//! `ROLLBACK` own a session-local DML buffer. Autocommit append and merge-on-read `INSERT`
//! and `COPY FROM STDIN` that arrive together share one snapshot. Open transactions never
//! join that grouper. Committed writes record samples on the process [`FlightRing`].

mod config;
mod copy;
mod encode;
mod metrics;
mod tx;
mod write_metrics;

pub(crate) use tx::{SESSION_TX, buffer_delete_if_open, buffer_insert_if_open, buffer_update_if_open, overlay_active, overlay_for_scan};
pub(crate) use write_metrics::{WRITE_REPORT, WriteReport, note_committed_write, note_failed_write, record_commit, record_write_report};

use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef as ArrowSchemaRef;
use async_trait::async_trait;
use datafusion::common::DataFusionError;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::Statement;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::parser::Parser;
use futures::{Sink, SinkExt, StreamExt};
use iceberg::{Catalog, Result};
use pgwire::api::auth::{DefaultServerParameterProvider, StartupHandler, finish_authentication, protocol_negotiation, save_startup_parameters_to_metadata};
use pgwire::api::portal::Portal;
use pgwire::api::query::{ExtendedQueryHandler, SimpleQueryHandler};
use pgwire::api::results::{DescribePortalResponse, DescribeStatementResponse, QueryResponse, Response, Tag};
use pgwire::api::stmt::{NoopQueryParser, StoredStatement};
use pgwire::api::{ClientInfo, ErrorHandler, METADATA_DATABASE, PgWireConnectionState, Type};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::startup::Authentication;
use pgwire::messages::{PgWireBackendMessage, PgWireFrontendMessage};
use tokio::net::{TcpListener, TcpStream};

use crate::commit::TableCommitter;
use crate::error::{mutex_lock, unexpected};
use crate::metrics::FlightRing;
use crate::mutate::{RowMutator, WriteMode};
use crate::runtime::WRITE_MODE_OVERRIDE;
use crate::sql::IndexedSession;
use crate::write_lock::{InsertGroups, LockingCommitter, TableWriteLocks};

use copy::{CopyInState, decode_copy, plan_copy, table_arrow_schema};

use tx::{SessionTx, TxState, commit_buffer};

pub use config::{MetricsSection, PgConfig, PgSection, PgTableSection};
pub use metrics::{ProducerMetrics, serve_metrics_on};

use encode::{EncodedSchema, count_rows, encode_rows, schema_of};

/// What the password matched. Admin is checked before write, write before read.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Read,
    Write,
    Admin,
}

struct PgSession {
    session: IndexedSession,
    catalog: Arc<dyn Catalog>,
    mutator: Arc<RowMutator>,
    tx: Arc<SessionTx>,
    metrics: Arc<FlightRing>,
    catalog_name: String,
    role: Mutex<Option<Role>>,
    write_mode: Mutex<Option<WriteMode>>,
    copy: Mutex<Option<CopyInState>>,
    read_tokens: Vec<String>,
    write_tokens: Vec<String>,
    admin_tokens: Vec<String>,
    parameters: DefaultServerParameterProvider,
    parser: Arc<NoopQueryParser>,
}

impl PgSession {
    async fn open(
        config: &PgConfig,
        catalog: Arc<dyn Catalog>,
        committer: Arc<dyn TableCommitter>,
        groups: Arc<InsertGroups>,
        locks: TableWriteLocks,
        metrics: Arc<FlightRing>,
    ) -> Result<Self> {
        let session_config = SessionConfig::new()
            .with_default_catalog_and_schema(config.pg.catalog_name.clone(), config.pg.schema.clone())
            .with_information_schema(false);
        let ctx = SessionContext::new_with_config(session_config);
        let session = IndexedSession::with_write_lane(ctx, &config.pg.catalog_name, Arc::clone(&catalog), committer, groups, locks)
            .await?
            .with_index_defaults(config.index_defaults_map());
        let mutator = session.row_mutator().ok_or_else(|| unexpected("postgres session needs a committer"))?;
        let mut parameters = DefaultServerParameterProvider::default();
        parameters.server_version = format!("14.0 (iceberg-index-ext {})", env!("CARGO_PKG_VERSION"));
        Ok(Self {
            session,
            tx: Arc::new(SessionTx::new(Arc::clone(&catalog), config.pg.group_commit_max_batch_rows)),
            catalog,
            mutator,
            metrics,
            catalog_name: config.pg.catalog_name.clone(),
            role: Mutex::new(None),
            write_mode: Mutex::new(None),
            copy: Mutex::new(None),
            read_tokens: config.read_tokens.clone(),
            write_tokens: config.write_tokens.clone(),
            admin_tokens: config.admin_tokens.clone(),
            parameters,
            parser: Arc::new(NoopQueryParser),
        })
    }

    fn authenticate(&self, password: &[u8]) -> Option<Role> {
        let admin = tokens_match(password, &self.admin_tokens);
        let write = tokens_match(password, &self.write_tokens);
        let read = tokens_match(password, &self.read_tokens);
        if admin {
            Some(Role::Admin)
        } else if write {
            Some(Role::Write)
        } else if read {
            Some(Role::Read)
        } else {
            None
        }
    }

    async fn statements(&self, sql: &str) -> Vec<Response> {
        let sql = sql.trim();
        if sql.is_empty() {
            return vec![Response::EmptyQuery];
        }
        if let Err(info) = self.reject_if_failed()
            && keyword(sql) != "rollback"
        {
            return vec![Response::Error(info)];
        }
        if is_show_write_mode(sql) {
            return vec![self.show_write_mode()];
        }
        if let Some(change) = parse_write_mode_set(sql) {
            return vec![match change {
                Ok(mode) => match mutex_lock(&self.write_mode, "write mode") {
                    Ok(mut slot) => {
                        *slot = mode;
                        Response::Execution(Tag::new("SET"))
                    }
                    Err(err) => self.fail_response(error_info("XX000", err.to_string())),
                },
                Err(message) => self.fail_response(error_info("22023", message)),
            }];
        }
        // REFRESH INDEX is not a sqlparser statement. Handle it before the parser,
        // which otherwise rejects the text and never reaches IndexedSession::sql.
        if keyword(sql) == "refresh" {
            return vec![self.refresh_statement(sql).await];
        }
        let stmts = match Parser::parse_sql(&GenericDialect {}, sql) {
            Ok(stmts) => stmts,
            Err(err) => return vec![self.fail_response(error_info("42601", err.to_string()))],
        };
        if stmts.is_empty() {
            return vec![Response::EmptyQuery];
        }
        let mut out = Vec::with_capacity(stmts.len());
        for stmt in &stmts {
            let text = if stmts.len() == 1 { sql.to_string() } else { stmt.to_string() };
            match self.one_statement(stmt, &text).await {
                Ok(response) => out.push(response),
                Err(info) => {
                    out.push(Response::Error(self.fail_if_open(*info)));
                    break;
                }
            }
        }
        out
    }

    async fn refresh_statement(&self, sql: &str) -> Response {
        let role = match mutex_lock(&self.role, "session role") {
            Ok(role) => *role,
            Err(err) => return Response::Error(Box::new(error_info("XX000", err.to_string()))),
        };
        if role.is_none() {
            return Response::Error(Box::new(error_info("28000", "not authenticated")));
        }
        if role == Some(Role::Read) {
            return Response::Error(Box::new(error_info("42501", "read login cannot change tables")));
        }
        if self.tx.in_transaction() {
            return Response::Error(self.fail_if_open(error_info("0A000", "not supported: REFRESH INDEX is not allowed while a transaction is open")));
        }
        match self.run_sql(sql).await {
            Ok(response) => response,
            Err(info) => Response::Error(self.fail_if_open(*info)),
        }
    }

    async fn one_statement(&self, stmt: &Statement, sql: &str) -> std::result::Result<Response, Box<ErrorInfo>> {
        match stmt {
            Statement::StartTransaction { .. } => return self.begin_tx(),
            Statement::Commit { .. } => return self.commit_tx().await,
            Statement::Rollback { .. } => return self.rollback_tx(),
            _ => {}
        }
        self.reject_if_failed()?;
        let role = *mutex_lock(&self.role, "session role").map_err(|e| Box::new(error_info("XX000", e.to_string())))?;
        if role.is_none() {
            return Err(Box::new(error_info("28000", "not authenticated")));
        }
        if role == Some(Role::Read) && mutates(stmt, sql) {
            return Err(Box::new(error_info("42501", "read login cannot change tables")));
        }
        if self.tx.in_transaction() && rejected_in_tx(stmt, sql) {
            return Err(Box::new(error_info(
                "0A000",
                "not supported: DDL and maintenance are not allowed while a transaction is open",
            )));
        }
        if let Statement::Copy { .. } = stmt {
            return self.start_copy(stmt).await;
        }
        self.run_sql(sql).await
    }

    async fn start_copy(&self, stmt: &Statement) -> std::result::Result<Response, Box<ErrorInfo>> {
        let search_path = self.session.search_path().map_err(|e| Box::new(error_info("XX000", e.to_string())))?;
        let plan = plan_copy(stmt, self.session.catalog_name(), &search_path).map_err(|e| Box::new(error_info(sqlstate_for(&e.to_string()), e.to_string())))?;
        let (_schema, columns) = table_arrow_schema(self.catalog.as_ref(), &plan.ident)
            .await
            .map_err(|e| Box::new(error_info(sqlstate_for(&e.to_string()), e.to_string())))?;
        let columns = if plan.columns.is_empty() { columns } else { plan.columns.len() };
        *mutex_lock(&self.copy, "copy state").map_err(|e| Box::new(error_info("XX000", e.to_string())))? = Some(CopyInState { plan, data: Vec::new() });
        Ok(Response::CopyIn(pgwire::api::results::CopyResponse::new(0, columns, vec![0; columns])))
    }

    fn begin_tx(&self) -> std::result::Result<Response, Box<ErrorInfo>> {
        match self.tx.begin().map_err(|e| Box::new(error_info("XX000", e.to_string())))? {
            Ok(()) => Ok(Response::TransactionStart(Tag::new("BEGIN"))),
            Err(_) => Err(Box::new(error_info("25001", "there is already a transaction in progress"))),
        }
    }

    fn rollback_tx(&self) -> std::result::Result<Response, Box<ErrorInfo>> {
        self.tx.rollback().map_err(|e| Box::new(error_info("XX000", e.to_string())))?;
        Ok(Response::TransactionEnd(Tag::new("ROLLBACK")))
    }

    async fn commit_tx(&self) -> std::result::Result<Response, Box<ErrorInfo>> {
        let (state, buffer) = self.tx.snapshot_buffer().map_err(|e| Box::new(error_info("XX000", e.to_string())))?;
        match state {
            TxState::Idle => return Ok(Response::TransactionEnd(Tag::new("COMMIT"))),
            TxState::Failed => {
                return Err(Box::new(error_info(
                    "25P02",
                    "current transaction is aborted, commands ignored until end of transaction block",
                )));
            }
            TxState::InTransaction => {}
        }
        if buffer.ops.is_empty() {
            self.tx.finish_commit().map_err(|e| Box::new(error_info("XX000", e.to_string())))?;
            return Ok(Response::TransactionEnd(Tag::new("COMMIT")));
        }
        let ident = buffer
            .table
            .clone()
            .ok_or_else(|| Box::new(error_info("XX000", "transaction buffer has no table")))?;
        let keyed = buffer.ops.iter().any(|op| {
            matches!(
                op,
                tx::SessionOp::Insert {
                    mode: WriteMode::MergeOnRead | WriteMode::MergeOnWrite,
                    ..
                } | tx::SessionOp::Delete { .. }
                    | tx::SessionOp::Update { .. }
            )
        });
        let mutator = Arc::clone(&self.mutator);
        let catalog = Arc::clone(&self.catalog);
        let table = ident.to_string();
        let started = std::time::Instant::now();
        let (out, wait) = crate::write_lock::with_commit_table(table.clone(), async move {
            let _guard = if keyed {
                crate::write_lock::fresh_merge_guard(mutator.committer()).await?
            } else {
                None
            };
            commit_buffer(&mutator, catalog.as_ref(), &buffer).await
        })
        .await;
        let recorded = match out {
            Ok(mut outcome) => {
                outcome.lock_wait_us = wait;
                outcome.mutate_us = (started.elapsed().as_micros() as u64).saturating_sub(wait);
                Ok(outcome)
            }
            Err(err) => Err(err),
        };
        record_commit(&self.metrics, &table, started, &recorded);
        match recorded {
            Ok(_) => {
                self.tx.finish_commit().map_err(|e| Box::new(error_info("XX000", e.to_string())))?;
                Ok(Response::TransactionEnd(Tag::new("COMMIT")))
            }
            Err(err) => {
                let _ = self.tx.fail();
                Err(Box::new(error_info(sqlstate_for(&err.to_string()), crate::failure::client_message(&err))))
            }
        }
    }

    fn reject_if_failed(&self) -> std::result::Result<(), Box<ErrorInfo>> {
        match self.tx.state() {
            Ok(TxState::Failed) => Err(Box::new(error_info(
                "25P02",
                "current transaction is aborted, commands ignored until end of transaction block",
            ))),
            Ok(_) => Ok(()),
            Err(err) => Err(Box::new(error_info("XX000", err.to_string()))),
        }
    }

    fn fail_if_open(&self, info: ErrorInfo) -> Box<ErrorInfo> {
        if matches!(self.tx.state(), Ok(TxState::InTransaction)) {
            let _ = self.tx.fail();
        }
        Box::new(info)
    }

    fn fail_response(&self, info: ErrorInfo) -> Response {
        Response::Error(self.fail_if_open(info))
    }

    async fn run_sql(&self, sql: &str) -> std::result::Result<Response, Box<ErrorInfo>> {
        let started = std::time::Instant::now();
        let report = WriteReport::new();
        let collected = WRITE_REPORT.scope(Arc::clone(&report), self.collect_sql(sql)).await;
        if is_write_sql(sql)
            && let Ok(slot) = mutex_lock(&report, "write report")
        {
            record_write_report(&self.metrics, started, &slot);
        }
        let (schema, batches) = collected.map_err(|e| Box::new(df_error(&e)))?;
        if !returns_rows(sql) {
            return Ok(execution_tag(sql, &schema, &batches));
        }
        let encoded = schema_of(&schema);
        let rows = encode_rows(&encoded, &batches).map_err(|e| Box::new(error_info("XX000", e.to_string())))?;
        let stream = futures::stream::iter(rows.into_iter().map(Ok));
        Ok(Response::Query(QueryResponse::new(encoded.fields, stream)))
    }

    async fn collect_sql(&self, sql: &str) -> std::result::Result<(ArrowSchemaRef, Vec<RecordBatch>), DataFusionError> {
        let mode = *mutex_lock(&self.write_mode, "write mode").map_err(|e| DataFusionError::External(Box::new(e)))?;
        let tx = Arc::clone(&self.tx);
        let run = async {
            SESSION_TX
                .scope(tx, async {
                    let df = self.session.sql(sql).await?;
                    let schema = Arc::new(df.schema().as_arrow().clone());
                    let batches = df.collect().await?;
                    Ok((schema, batches))
                })
                .await
        };
        match mode {
            Some(mode) => WRITE_MODE_OVERRIDE.scope(mode, run).await,
            None => run.await,
        }
    }

    fn show_write_mode(&self) -> Response {
        let mode = match mutex_lock(&self.write_mode, "write mode") {
            Ok(mode) => mode,
            Err(err) => return Response::Error(Box::new(error_info("XX000", err.to_string()))),
        };
        let text = match *mode {
            Some(WriteMode::Append) => "append",
            Some(WriteMode::MergeOnRead) => "merge_on_read",
            Some(WriteMode::MergeOnWrite) => "merge_on_write",
            None => "default",
        };
        let encoded = schema_of(&arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "iceberg.write_mode",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let batch = match RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "iceberg.write_mode",
                arrow_schema::DataType::Utf8,
                false,
            )])),
            vec![Arc::new(arrow_array::StringArray::from(vec![text]))],
        ) {
            Ok(batch) => batch,
            Err(err) => return Response::Error(Box::new(error_info("XX000", err.to_string()))),
        };
        let rows = encode_rows(&encoded, &[batch]).unwrap_or_default();
        Response::Query(QueryResponse::new(encoded.fields, futures::stream::iter(rows.into_iter().map(Ok))))
    }

    async fn describe(&self, sql: &str) -> PgWireResult<EncodedSchema> {
        if is_show_write_mode(sql) {
            let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new("iceberg.write_mode", arrow_schema::DataType::Utf8, false)]);
            return Ok(schema_of(&schema));
        }
        if !returns_rows(sql) {
            return Ok(schema_of(&arrow_schema::Schema::empty()));
        }
        let sql = bind_literals(sql, &vec![Bound::Null; placeholder_count(sql)]);
        let df = self.session.sql(&sql).await.map_err(|e| PgWireError::UserError(Box::new(df_error(&e))))?;
        Ok(schema_of(df.schema().as_arrow()))
    }
}

#[async_trait]
impl StartupHandler for PgSession {
    async fn on_startup<C>(&self, client: &mut C, message: PgWireFrontendMessage) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        use futures::SinkExt;
        match message {
            PgWireFrontendMessage::Startup(ref startup) => {
                protocol_negotiation(client, startup).await?;
                save_startup_parameters_to_metadata(client, startup);
                client.set_state(pgwire::api::PgWireConnectionState::AuthenticationInProgress);
                client.send(PgWireBackendMessage::Authentication(Authentication::CleartextPassword)).await?;
            }
            PgWireFrontendMessage::PasswordMessageFamily(pwd) => {
                let pwd = pwd.into_password()?;
                let database = client.metadata().get(METADATA_DATABASE).map(String::as_str).unwrap_or("");
                if !database.is_empty() && database != self.catalog_name {
                    return Err(PgWireError::UserError(Box::new(error_info(
                        "3D000",
                        format!("database {database} does not exist"),
                    ))));
                }
                let user = client.metadata().get("user").cloned().unwrap_or_default();
                match self.authenticate(pwd.password.as_bytes()) {
                    Some(role) => {
                        *mutex_lock(&self.role, "session role").map_err(|e| PgWireError::ApiError(Box::new(e)))? = Some(role);
                        finish_authentication(client, &self.parameters).await?;
                    }
                    None => return Err(PgWireError::InvalidPassword(user)),
                }
            }
            _ => {}
        }
        Ok(())
    }
}

#[async_trait]
impl SimpleQueryHandler for PgSession {
    async fn do_query<C>(&self, _client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + pgwire::api::ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        Ok(self.statements(query).await)
    }
}

#[async_trait]
impl ExtendedQueryHandler for PgSession {
    type Statement = String;
    type QueryParser = NoopQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        Arc::clone(&self.parser)
    }

    async fn do_query<C>(&self, _client: &mut C, portal: &Portal<Self::Statement>, _max_rows: usize) -> PgWireResult<Response>
    where
        C: ClientInfo + pgwire::api::ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = bind_portal(&portal.statement.statement, portal);
        let mut responses = self.statements(&sql).await;
        Ok(responses.pop().unwrap_or(Response::EmptyQuery))
    }

    async fn do_describe_statement<C>(&self, _client: &mut C, target: &StoredStatement<Self::Statement>) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + pgwire::api::ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let encoded = self.describe(&target.statement).await?;
        let parameters = if target.parameter_types.is_empty() {
            vec![Type::TEXT; placeholder_count(&target.statement)]
        } else {
            target.parameter_types.clone()
        };
        Ok(DescribeStatementResponse::new(parameters, (*encoded.fields).clone()))
    }

    async fn do_describe_portal<C>(&self, _client: &mut C, target: &Portal<Self::Statement>) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + pgwire::api::ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: pgwire::api::store::PortalStore<Statement = Self::Statement>,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let sql = bind_portal(&target.statement.statement, target);
        let encoded = self.describe(&sql).await?;
        Ok(DescribePortalResponse::new((*encoded.fields).clone()))
    }
}

#[async_trait]
impl pgwire::api::copy::CopyHandler for PgSession {
    async fn on_copy_data<C>(&self, _client: &mut C, copy_data: pgwire::messages::copy::CopyData) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let mut slot = mutex_lock(&self.copy, "copy state").map_err(|e| PgWireError::ApiError(Box::new(e)))?;
        let Some(state) = slot.as_mut() else {
            return Err(PgWireError::UserError(Box::new(error_info(
                "08P01",
                "COPY data received with no COPY in progress",
            ))));
        };
        state.data.extend_from_slice(&copy_data.data);
        Ok(())
    }

    async fn on_copy_done<C>(&self, client: &mut C, _done: pgwire::messages::copy::CopyDone) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match self.finish_copy().await {
            Ok(rows) => {
                self.apply_copy_tx_status(client);
                pgwire::api::query::send_execution_response(client, Tag::new("COPY").with_rows(rows as usize)).await?;
                // pgwire 0.34 leaves extended-protocol COPY in CopyInProgress, so the
                // following Sync is dropped and the client waits forever for ReadyForQuery.
                if matches!(client.state(), PgWireConnectionState::CopyInProgress(true)) {
                    client.set_state(PgWireConnectionState::ReadyForQuery);
                }
                Ok(())
            }
            Err(info) => {
                self.apply_copy_tx_status(client);
                Err(PgWireError::UserError(info))
            }
        }
    }

    async fn on_copy_fail<C>(&self, client: &mut C, fail: pgwire::messages::copy::CopyFail) -> PgWireError
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: std::fmt::Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let _ = mutex_lock(&self.copy, "copy state").map(|mut slot| slot.take());
        if matches!(self.tx.state(), Ok(TxState::InTransaction)) {
            let _ = self.tx.fail();
        }
        self.apply_copy_tx_status(client);
        PgWireError::UserError(Box::new(error_info("57014", format!("COPY IN mode terminated by the user: {}", fail.message))))
    }
}

impl PgSession {
    fn apply_copy_tx_status<C: ClientInfo>(&self, client: &mut C) {
        let status = match self.tx.state() {
            Ok(TxState::InTransaction) => pgwire::messages::response::TransactionStatus::Transaction,
            Ok(TxState::Failed) => pgwire::messages::response::TransactionStatus::Error,
            _ => pgwire::messages::response::TransactionStatus::Idle,
        };
        client.set_transaction_status(status);
    }

    async fn finish_copy(&self) -> std::result::Result<u64, Box<ErrorInfo>> {
        let state = mutex_lock(&self.copy, "copy state")
            .map_err(|e| Box::new(error_info("XX000", e.to_string())))?
            .take()
            .ok_or_else(|| Box::new(error_info("08P01", "COPY done received with no COPY in progress")))?;
        let started = std::time::Instant::now();
        let report = WriteReport::new();
        let result = WRITE_REPORT
            .scope(Arc::clone(&report), async {
                let (schema, _) = table_arrow_schema(self.catalog.as_ref(), &state.plan.ident).await?;
                let batch = decode_copy(&schema, &state.plan.columns, &state.plan.format, &state.data)?;
                if batch.num_rows() == 0 {
                    return Ok(0);
                }
                let mode = *mutex_lock(&self.write_mode, "write mode").map_err(|e| unexpected(e.to_string()))?;
                let tx = Arc::clone(&self.tx);
                let session = &self.session;
                let ident = state.plan.ident.clone();
                let run = async { SESSION_TX.scope(tx, session.insert_rows(ident, vec![batch])).await };
                match mode {
                    Some(mode) => WRITE_MODE_OVERRIDE.scope(mode, run).await,
                    None => run.await,
                }
            })
            .await;
        if let Ok(slot) = mutex_lock(&report, "write report") {
            record_write_report(&self.metrics, started, &slot);
        }
        match result {
            Ok(rows) => Ok(rows),
            Err(err) => {
                if matches!(self.tx.state(), Ok(TxState::InTransaction)) {
                    let _ = self.tx.fail();
                }
                Err(Box::new(error_info(sqlstate_for(&err.to_string()), crate::failure::client_message(&err))))
            }
        }
    }
}

/// Listen on `config.pg.listen`, open the catalog, and serve until the process stops.
pub async fn serve(config: PgConfig) -> Result<()> {
    config.validate()?;
    let listener = TcpListener::bind(&config.pg.listen)
        .await
        .map_err(|e| unexpected(format!("listen {}: {e}", config.pg.listen)))?;
    let (catalog, committer) = crate::catalog_io::connect(&config.catalog).await?;
    serve_on(listener, config, catalog, committer).await
}

/// Accept connections on an already bound listener. Tests pass a memory catalog here.
pub async fn serve_on(listener: TcpListener, config: PgConfig, catalog: Arc<dyn Catalog>, committer: Arc<dyn TableCommitter>) -> Result<()> {
    if let Ok(addr) = listener.local_addr() {
        tracing::info!("postgres wire listening on {addr}");
    }
    let locks = TableWriteLocks::default();
    let locking = Arc::new(LockingCommitter::new(committer, locks.clone()));
    let groups = Arc::new(InsertGroups::new(
        config.pg.group_commit_linger_ms,
        config.pg.group_commit_max_batch_rows,
        Arc::clone(&locking),
    ));
    let committer: Arc<dyn TableCommitter> = locking;
    let metrics = metrics::start_from_config(&config).await?.ring();
    loop {
        let (socket, _) = listener.accept().await.map_err(|e| unexpected(format!("accept: {e}")))?;
        let config = config.clone();
        let catalog = Arc::clone(&catalog);
        let committer = Arc::clone(&committer);
        let groups = Arc::clone(&groups);
        let locks = locks.clone();
        let metrics = Arc::clone(&metrics);
        tokio::spawn(async move {
            if let Err(err) = run_connection(socket, &config, catalog, committer, groups, locks, metrics).await {
                tracing::warn!("postgres connection closed: {err}");
            }
        });
    }
}

async fn run_connection(
    socket: TcpStream,
    config: &PgConfig,
    catalog: Arc<dyn Catalog>,
    committer: Arc<dyn TableCommitter>,
    groups: Arc<InsertGroups>,
    locks: TableWriteLocks,
    metrics: Arc<FlightRing>,
) -> std::result::Result<(), String> {
    let session = PgSession::open(config, catalog, committer, groups, locks, metrics)
        .await
        .map_err(|e| e.to_string())?;
    drive_connection(socket, Arc::new(session)).await.map_err(|e| e.to_string())
}

/// `pgwire` 0.34's `process_socket` ignores `Terminate` and keeps reading, so a
/// client that waits for the server to drop the socket (asyncpg `close`) sits
/// until its command timeout. Shut the socket down when the client says goodbye.
async fn drive_connection(tcp: TcpStream, session: Arc<PgSession>) -> std::io::Result<()> {
    use std::time::Duration;

    use pgwire::api::NoopHandler;
    use pgwire::tokio::server::{negotiate_tls, process_error, process_message};
    use tokio::time::sleep;

    let startup_timeout = sleep(Duration::from_secs(60));
    tokio::pin!(startup_timeout);
    let negotiated = tokio::select! {
        _ = &mut startup_timeout => return Ok(()),
        socket = negotiate_tls::<String>(tcp, None) => socket?,
    };
    let Some(mut socket) = negotiated else {
        return Ok(());
    };

    let cancel_handler = Arc::new(NoopHandler);
    let error_handler = Arc::new(NoopHandler);

    loop {
        let msg = if matches!(
            socket.state(),
            PgWireConnectionState::AwaitingStartup | PgWireConnectionState::AuthenticationInProgress
        ) {
            tokio::select! {
                _ = &mut startup_timeout => None,
                msg = socket.next() => msg,
            }
        } else {
            socket.next().await
        };
        let Some(Ok(msg)) = msg else {
            break;
        };
        if matches!(msg, PgWireFrontendMessage::Terminate(_)) {
            let _ = socket.close().await;
            break;
        }
        let is_extended_query = match socket.state() {
            PgWireConnectionState::CopyInProgress(is_extended_query) => is_extended_query,
            _ => msg.is_extended_query(),
        };
        if let Err(mut err) = process_message(
            msg,
            &mut socket,
            Arc::clone(&session),
            Arc::clone(&session),
            Arc::clone(&session),
            Arc::clone(&session),
            Arc::clone(&cancel_handler),
        )
        .await
        {
            error_handler.on_error(&socket, &mut err);
            process_error(&mut socket, err, is_extended_query).await?;
        }
    }
    Ok(())
}

fn error_info(code: &str, message: impl Into<String>) -> ErrorInfo {
    ErrorInfo::new("ERROR".to_string(), code.to_string(), message.into())
}

fn df_error(err: &DataFusionError) -> ErrorInfo {
    let message = err.to_string();
    error_info(sqlstate_for(&message), message)
}

fn sqlstate_for(message: &str) -> &'static str {
    // `classify_failure_text` checks `commit_state_unknown` before a conflict substring.
    if let Some(failure) = crate::failure::classify_failure_text(message) {
        return failure.sqlstate();
    }
    let lower = message.to_ascii_lowercase();
    if lower.contains("not found") || lower.contains("does not exist") {
        "42P01"
    } else if lower.contains("catalogcommitconflicts") || lower.contains("commit conflict") {
        "40001"
    } else if lower.contains("not implemented") || lower.contains("not supported") || lower.contains("unsupported") {
        "0A000"
    } else if lower.contains("parser") || lower.contains("syntax error") || lower.contains("parse error") {
        "42601"
    } else {
        "XX000"
    }
}

fn returns_rows(sql: &str) -> bool {
    matches!(keyword(sql).as_str(), "select" | "with" | "values" | "explain" | "show" | "table" | "refresh")
}

fn is_write_sql(sql: &str) -> bool {
    matches!(keyword(sql).as_str(), "insert" | "update" | "delete")
}

fn execution_tag(sql: &str, schema: &ArrowSchemaRef, batches: &[RecordBatch]) -> Response {
    let name = tag_name(sql);
    let mut tag = Tag::new(name);
    if let Some(n) = count_rows(schema, batches) {
        if name == "INSERT" {
            tag = tag.with_oid(0).with_rows(n);
        } else if matches!(name, "UPDATE" | "DELETE" | "SELECT") {
            tag = tag.with_rows(n);
        }
    }
    Response::Execution(tag)
}

fn tag_name(sql: &str) -> &'static str {
    let mut words = sql.split_whitespace();
    let first = words.next().unwrap_or("").trim_end_matches(';').to_ascii_lowercase();
    let second = words.next().unwrap_or("").trim_end_matches(';').to_ascii_lowercase();
    match first.as_str() {
        "insert" => "INSERT",
        "update" => "UPDATE",
        "delete" => "DELETE",
        "create" => match second.as_str() {
            "table" => "CREATE TABLE",
            "schema" | "database" => "CREATE SCHEMA",
            "index" => "CREATE INDEX",
            _ => "CREATE",
        },
        "drop" => match second.as_str() {
            "table" => "DROP TABLE",
            "schema" | "database" => "DROP SCHEMA",
            "index" => "DROP INDEX",
            _ => "DROP",
        },
        "alter" => "ALTER TABLE",
        "set" => "SET",
        "refresh" => "REFRESH",
        _ => "SELECT",
    }
}

fn keyword(sql: &str) -> String {
    sql.split_whitespace().next().unwrap_or("").trim_end_matches(';').to_ascii_lowercase()
}

fn rejected_in_tx(stmt: &Statement, sql: &str) -> bool {
    match stmt {
        Statement::Query(_) => {
            let lower = sql.to_ascii_lowercase();
            lower.contains("iceberg_compact")
                || lower.contains("iceberg_expire")
                || lower.contains("iceberg_drop_partition")
                || lower.contains("iceberg_set_index_state")
        }
        Statement::Insert(_) | Statement::Update { .. } | Statement::Delete(_) | Statement::Copy { .. } => false,
        Statement::Explain { .. }
        | Statement::ExplainTable { .. }
        | Statement::ShowVariable { .. }
        | Statement::ShowVariables { .. }
        | Statement::ShowTables { .. }
        | Statement::ShowSchemas { .. }
        | Statement::StartTransaction { .. }
        | Statement::Commit { .. }
        | Statement::Rollback { .. }
        | Statement::Set(_) => false,
        _ => true,
    }
}

fn mutates(stmt: &Statement, sql: &str) -> bool {
    match stmt {
        Statement::Query(_) => {
            let lower = sql.to_ascii_lowercase();
            lower.contains("iceberg_compact")
                || lower.contains("iceberg_expire")
                || lower.contains("iceberg_drop_partition")
                || lower.contains("iceberg_set_index_state")
        }
        Statement::Explain { .. }
        | Statement::ExplainTable { .. }
        | Statement::ShowVariable { .. }
        | Statement::ShowVariables { .. }
        | Statement::ShowTables { .. }
        | Statement::ShowSchemas { .. }
        | Statement::StartTransaction { .. }
        | Statement::Commit { .. }
        | Statement::Rollback { .. }
        | Statement::Set(_) => false,
        _ => true,
    }
}

fn is_show_write_mode(sql: &str) -> bool {
    sql.trim().trim_end_matches(';').trim().eq_ignore_ascii_case("show iceberg.write_mode")
}

fn parse_write_mode_set(sql: &str) -> Option<std::result::Result<Option<WriteMode>, String>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let lower = trimmed.to_ascii_lowercase();
    if lower == "reset iceberg.write_mode" {
        return Some(Ok(None));
    }
    let rest = lower.strip_prefix("set iceberg.write_mode")?.trim();
    let value = if let Some(v) = rest.strip_prefix('=').or_else(|| rest.strip_prefix("to")) {
        v.trim()
    } else {
        rest
    };
    let value = value.trim_matches('\'').trim_matches('"').trim();
    if value.is_empty() {
        return Some(Err("SET iceberg.write_mode needs a value".to_string()));
    }
    Some(match value {
        "append" => Ok(Some(WriteMode::Append)),
        "merge_on_read" => Ok(Some(WriteMode::MergeOnRead)),
        "merge_on_write" => Ok(Some(WriteMode::MergeOnWrite)),
        "default" => Ok(None),
        other => Err(format!("unsupported write mode {other}")),
    })
}

fn tokens_match(password: &[u8], tokens: &[String]) -> bool {
    let mut matched = false;
    for token in tokens {
        matched |= constant_eq(password, token.as_bytes());
    }
    matched
}

fn constant_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[derive(Clone)]
enum Bound {
    Null,
    Raw(String),
    Quoted(String),
}

fn bind_portal(sql: &str, portal: &Portal<String>) -> String {
    let types = &portal.statement.parameter_types;
    let bounds = portal
        .parameters
        .iter()
        .enumerate()
        .map(|(i, param)| match param {
            None => Bound::Null,
            Some(bytes) => {
                let ty = types.get(i).cloned().unwrap_or(Type::UNKNOWN);
                decode_param(&ty, bytes, portal.parameter_format.is_text(i))
            }
        })
        .collect::<Vec<_>>();
    bind_literals(sql, &bounds)
}

fn decode_param(ty: &Type, bytes: &[u8], text: bool) -> Bound {
    if text {
        let s = String::from_utf8_lossy(bytes);
        if is_numeric_type(ty) || ty == &Type::BOOL {
            return Bound::Raw(s.into_owned());
        }
        return Bound::Quoted(s.into_owned());
    }
    if ty == &Type::INT2 && bytes.len() == 2 {
        return Bound::Raw(i16::from_be_bytes([bytes[0], bytes[1]]).to_string());
    }
    if ty == &Type::INT4 && bytes.len() == 4 {
        return Bound::Raw(i32::from_be_bytes(bytes.try_into().unwrap_or([0; 4])).to_string());
    }
    if ty == &Type::INT8 && bytes.len() == 8 {
        return Bound::Raw(i64::from_be_bytes(bytes.try_into().unwrap_or([0; 8])).to_string());
    }
    if ty == &Type::BOOL && bytes.len() == 1 {
        return Bound::Raw(if bytes[0] == 0 { "false" } else { "true" }.to_string());
    }
    if ty == &Type::FLOAT4 && bytes.len() == 4 {
        return Bound::Raw(f32::from_be_bytes(bytes.try_into().unwrap_or([0; 4])).to_string());
    }
    if ty == &Type::FLOAT8 && bytes.len() == 8 {
        return Bound::Raw(f64::from_be_bytes(bytes.try_into().unwrap_or([0; 8])).to_string());
    }
    match String::from_utf8(bytes.to_vec()) {
        Ok(s) => Bound::Quoted(s),
        Err(_) => Bound::Quoted(String::new()),
    }
}

fn is_numeric_type(ty: &Type) -> bool {
    ty == &Type::INT2 || ty == &Type::INT4 || ty == &Type::INT8 || ty == &Type::FLOAT4 || ty == &Type::FLOAT8 || ty == &Type::NUMERIC
}

fn bind_literals(sql: &str, params: &[Bound]) -> String {
    let mut out = sql.to_string();
    for (i, param) in params.iter().enumerate().rev() {
        let lit = match param {
            Bound::Null => "NULL".to_string(),
            Bound::Raw(s) => s.clone(),
            Bound::Quoted(s) => quote_literal(s),
        };
        out = replace_placeholder(&out, i + 1, &lit);
    }
    out
}

fn replace_placeholder(sql: &str, n: usize, lit: &str) -> String {
    let pat = format!("${n}");
    let mut out = String::with_capacity(sql.len() + lit.len());
    let mut rest = sql;
    while let Some(pos) = rest.find(&pat) {
        let after = pos + pat.len();
        let boundary = rest[after..].chars().next().is_none_or(|c| !c.is_ascii_digit());
        if boundary {
            out.push_str(&rest[..pos]);
            out.push_str(lit);
            rest = &rest[after..];
        } else {
            out.push_str(&rest[..after]);
            rest = &rest[after..];
        }
    }
    out.push_str(rest);
    out
}

fn quote_literal(s: &str) -> String {
    let mut out = String::from("'");
    for c in s.chars() {
        if c == '\'' {
            out.push('\'');
        }
        out.push(c);
    }
    out.push('\'');
    out
}

fn placeholder_count(sql: &str) -> usize {
    let mut max = 0usize;
    let bytes = sql.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            let mut j = i + 1;
            let mut n = 0usize;
            let mut any = false;
            while j < bytes.len() && bytes[j].is_ascii_digit() {
                any = true;
                n = n.saturating_mul(10).saturating_add((bytes[j] - b'0') as usize);
                j += 1;
            }
            if any {
                max = max.max(n);
            }
            i = j;
        } else {
            i += 1;
        }
    }
    max
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn longer_placeholder_is_left_intact() {
        let sql = bind_literals("SELECT $1, $10, $2", &[Bound::Raw("1".into()), Bound::Quoted("a".into())]);
        assert_eq!(sql, "SELECT 1, $10, 'a'");
    }

    #[test]
    fn write_failure_text_maps_to_sqlstate() {
        assert_eq!(sqlstate_for("External error: CatalogCommitConflicts => commit conflict"), "40001");
        assert_eq!(sqlstate_for("commit_unknown: commit conflict: lost"), "XX000");
        assert_eq!(sqlstate_for("commit conflict: commit_state_unknown"), "XX000");
        assert_eq!(sqlstate_for("ingest_refuse:duplicate_key:request:0"), "23505");
        assert_eq!(sqlstate_for("table ns.orders does not exist"), "42P01");
        assert_eq!(sqlstate_for("feature is not supported"), "0A000");
    }
}
