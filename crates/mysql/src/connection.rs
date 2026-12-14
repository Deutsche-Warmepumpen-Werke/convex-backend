use std::{
    env,
    io::ErrorKind,
    marker::PhantomData,
    mem,
    path::PathBuf,
    str::FromStr,
    sync::{
        atomic::{
            AtomicUsize,
            Ordering,
        },
        Arc,
        OnceLock,
        Weak,
    },
    time::Duration,
};

use ::metrics::StaticMetricLabel;
use anyhow::Context as _;
use common::{
    errors::{
        database_deadlock_error,
        database_operational_error,
        database_timeout_error,
        DatabaseOperationalError,
        DatabaseTimeoutError,
    },
    fastrace_helpers::FutureExt as _,
    knobs::{
        DATABASE_USE_PREPARED_STATEMENTS,
        MYSQL_CONNECT_TIMEOUT,
        MYSQL_INACTIVE_CONNECTION_LIFETIME,
        MYSQL_MAX_CONNECTIONS,
        MYSQL_MAX_CONNECTION_LIFETIME,
        MYSQL_MAX_QUERY_RETRIES,
        MYSQL_TIMEOUT,
    },
    pool_stats::{
        ConnectionPoolStats,
        ConnectionTracker,
    },
    runtime::{
        assert_send,
        tokio_spawn,
        Runtime,
    },
};
use dynfmt::{
    ArgumentSpec,
    Error,
    Format,
    FormatArgs,
    Position,
};
use fastrace::func_path;
use futures::{
    future,
    pin_mut,
    select_biased,
    Future,
    FutureExt as _,
    Stream,
    TryFutureExt as _,
    TryStreamExt,
};
use metrics::{
    ProgressCounter,
    Timer,
};
use mysql_async::{
    prelude::Queryable,
    Conn,
    DriverError,
    IoError,
    IsolationLevel,
    Opts,
    OptsBuilder,
    Params,
    Pool,
    PoolConstraints,
    PoolOpts,
    Row,
    TxOpts,
    Value as MySqlValue,
};
use parking_lot::Mutex;
use prometheus::VMHistogramVec;
use rand::Rng as _;
use scopeguard::ScopeGuard;
use tokio::{
    sync::{
        Notify,
        OnceCell,
        RwLock,
        RwLockReadGuard,
        Semaphore,
        SemaphorePermit,
    },
    task::JoinHandle,
    time::{
        sleep,
        Instant,
    },
};
use url::Url;

use crate::{
    cancellation::{
        CancellationReservation,
        MySqlCancellationController,
        MySqlConnectionIdTopology,
    },
    connection_rate_limiter::ConnectionRateLimiter,
    metrics::{
        begin_transaction_timer,
        commit_timer,
        connection_lifetime_timer,
        get_connection_timer,
        log_connection_create_failed,
        log_connection_returned_to_pool,
        log_discarded_connection,
        log_execute,
        log_large_statement,
        log_query,
        log_query_result,
        log_transaction,
        new_connection_pool_stats,
        query_progress_counter,
        DiscardReason,
        LARGE_STATEMENT_THRESHOLD,
    },
};

fn classify_mysql_error(e: mysql_async::Error) -> anyhow::Error {
    match e {
        mysql_async::Error::Driver(
            DriverError::PoolDisconnected | DriverError::ConnectionClosed,
        )
        | mysql_async::Error::Server(mysql_async::ServerError {
            // Expected operational MySQL/Aurora errors:
            code:
            | 1290 // EROptionPreventsStatement "The MySQL server is running with the --read-only option so it cannot execute this statement"
            | 2013 // CRServerLost
            | 1053 // ERServerShutdown
            | 1040 // ERConCount "Too many connections"
            | 1045 // ERAccessDeniedError, also returned for RDS IAM auth proxy faults
            , ..
        }) => {
            database_operational_error(e.into())
        },
        mysql_async::Error::Io(ref io_error) if is_operational_mysql_io_error(io_error) => {
            database_operational_error(e.into())
        },
        mysql_async::Error::Server(mysql_async::ServerError {
            // ERUnknownError
            code: 1105,
            ref message,
            ..
        }) if message.contains("connection timed out") =>         {
            database_operational_error(e.into())
        },
        mysql_async::Error::Server(mysql_async::ServerError {
            code: ER_LOCK_DEADLOCK,
            ..
        }) => database_deadlock_error(e.into()),
        _ => e.into(),
    }
}

fn is_operational_mysql_io_error(error: &IoError) -> bool {
    let IoError::Io(error) = error else {
        return false;
    };
    matches!(
        error.kind(),
        ErrorKind::ConnectionRefused | ErrorKind::ConnectionReset | ErrorKind::UnexpectedEof
    ) ||
        // This DNS failure shares an ErrorKind with unrelated errors; match
        // its exact message to identify temporary resolution failures.
        error.to_string()
            == "failed to lookup address information: Temporary failure in name resolution"
}

const ER_LOCK_DEADLOCK: u16 = 1213;
pub(crate) const ER_NO_SUCH_TABLE: u16 = 1146;

pub(crate) fn is_no_such_table_error(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|error| error.downcast_ref::<mysql_async::ServerError>())
        .any(|database_error| database_error.code == ER_NO_SUCH_TABLE)
}

// Guard against connections hanging during bootstrapping -- which means
// instances can't start -- and during commit -- which means all future commits
// fail with OCC errors.
//
// To avoid these problems, wrap anything that talks to mysql in with_timeout
// which will panic, cleaning up all broken connections,
// if the future takes more than `MYSQL_TIMEOUT` to complete.
pub(crate) async fn with_timeout<R, Fut: Future<Output = Result<R, mysql_async::Error>>>(
    f: Fut,
) -> anyhow::Result<R> {
    with_anyhow_timeout(f.map_err(classify_mysql_error)).await
}

fn default_deadline() -> Instant {
    Instant::now() + Duration::from_secs(*MYSQL_TIMEOUT)
}

async fn with_anyhow_timeout<R>(f: impl Future<Output = anyhow::Result<R>>) -> anyhow::Result<R> {
    select_biased! {
        r = f.fuse() => r,
        _ = sleep(Duration::from_secs(*MYSQL_TIMEOUT)).fuse() => Err(
            anyhow::anyhow!(database_timeout_error("MySQL"))),
    }
}

struct MySQLFormatArguments {
    escaped_db_name: String,
    params: Vec<String>,
}

impl FormatArgs for MySQLFormatArguments {
    fn get_index(&self, index: usize) -> Result<Option<dynfmt::Argument<'_>>, ()> {
        self.params.get_index(index)
    }

    fn get_key(&self, key: &str) -> Result<Option<dynfmt::Argument<'_>>, ()> {
        match key {
            "db_name" => Ok(Some(&self.escaped_db_name)),
            _ => panic!("Unexpected named argument {key}"),
        }
    }
}

const DB_NAME_ARGUMENT_PATTERN: &str = "@db_name";

// Formats @db_name and ?
struct MySQLRawStatementFormat;

impl<'f> Format<'f> for MySQLRawStatementFormat {
    type Iter = impl Iterator<Item = Result<ArgumentSpec<'f>, Error<'f>>>;

    fn iter_args(&self, format: &'f str) -> Result<Self::Iter, Error<'f>> {
        let db_name_iter = format
            .match_indices(DB_NAME_ARGUMENT_PATTERN)
            .map(|(index, _)| {
                Ok(
                    ArgumentSpec::new(index, index + DB_NAME_ARGUMENT_PATTERN.len())
                        .with_position(Position::Key("db_name")),
                )
            });
        let args_iter = format
            .match_indices('?')
            .map(|(index, _)| Ok(ArgumentSpec::new(index, index + 1)));
        // The resulting iterator should be sorted.
        let mut args: Vec<_> = db_name_iter.chain(args_iter).collect();
        args.sort_by_key(|arg| match arg {
            Ok(arg) => arg.start(),
            Err(_) => 0,
        });
        Ok::<Self::Iter, _>(args.into_iter())
    }
}

// Formats a MySQL query with position parameters into a string, so it can be
// used with the text protocol.
fn format_mysql_text_protocol(
    db_name: &str,
    statement: &str,
    params: Vec<MySqlValue>,
    labels: &[StaticMetricLabel],
) -> anyhow::Result<String> {
    let args = MySQLFormatArguments {
        escaped_db_name: format!("`{db_name}`"),
        params: params
            .into_iter()
            .map(|p| match p {
                MySqlValue::NULL => "NULL".to_owned(),
                MySqlValue::Bytes(bytes) => format!("x'{}'", const_hex::display(bytes)),
                MySqlValue::Int(i) => format!("{i}"),
                MySqlValue::UInt(u) => format!("{u}"),
                // We don't use the following and I don't want to deal with escaping them.
                MySqlValue::Float(_) => panic!("Float MySQL argument not supported"),
                MySqlValue::Double(_) => panic!("Double MySQL argument not supported"),
                MySqlValue::Date(..) => panic!("Date MySQL argument not supported"),
                MySqlValue::Time(..) => panic!("Time MySQL argument not supported"),
            })
            .collect(),
    };
    let result = MySQLRawStatementFormat
        .format(statement, args)
        .map_err(|e| anyhow::anyhow!("failed to format statement: {e}"))?
        .to_string();
    if result.len() > LARGE_STATEMENT_THRESHOLD {
        log_large_statement(labels.to_vec());
    }
    Ok(result)
}

// Formats @db_name
struct MySQLPreparedStatementFormat;

impl<'f> Format<'f> for MySQLPreparedStatementFormat {
    type Iter = impl Iterator<Item = Result<ArgumentSpec<'f>, Error<'f>>>;

    fn iter_args(&self, format: &'f str) -> Result<Self::Iter, Error<'f>> {
        Ok::<Self::Iter, _>(
            format
                .match_indices(DB_NAME_ARGUMENT_PATTERN)
                .map(|(index, _)| {
                    Ok(
                        ArgumentSpec::new(index, index + DB_NAME_ARGUMENT_PATTERN.len())
                            .with_position(Position::Key("db_name")),
                    )
                }),
        )
    }
}

// Formats a MySQL query by only replacing the @db_name but leaves positional
// arguments alone. To be used with MySQL binary protocol.
fn format_mysql_binary_protocol(db_name: &str, statement: &str) -> anyhow::Result<String> {
    let args = MySQLFormatArguments {
        escaped_db_name: format!("`{db_name}`"),
        params: vec![], // No positional arguments.
    };
    Ok(MySQLPreparedStatementFormat
        .format(statement, args)
        .map_err(|e| anyhow::anyhow!("failed to format statement: {e}"))?
        .to_string())
}

/// A MySQL connection, owned by either the connection pool
/// ([`ConvexMySqlPool`]), or by an active connection ([`MySqlConnection`]).
struct PooledConnection {
    conn: Conn,
    /// See [`MYSQL_MAX_CONNECTION_LIFETIME`].
    expires_at: Instant,
    last_used: Instant,
    _established: EstablishedGuard,
}

/// Counts a connection in [`ConvexMySqlPool::established`] until dropped.
struct EstablishedGuard(Arc<AtomicUsize>);

impl EstablishedGuard {
    fn new(established: &Arc<AtomicUsize>) -> Self {
        established.fetch_add(1, Ordering::Relaxed);
        Self(established.clone())
    }
}

impl Drop for EstablishedGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

impl PooledConnection {
    fn new(conn: Conn, established: &Arc<AtomicUsize>) -> Self {
        // Jitter by up to 20% so that connections opened together are not all
        // recycled together.
        let jitter = rand::rng().random_range(Duration::ZERO..=*MYSQL_MAX_CONNECTION_LIFETIME / 5);
        let now = Instant::now();
        Self {
            conn,
            expires_at: now + *MYSQL_MAX_CONNECTION_LIFETIME + jitter,
            last_used: now,
            _established: EstablishedGuard::new(established),
        }
    }

    fn is_expired(&self) -> bool {
        Instant::now() >= self.expires_at
    }

    /// When the idle worker closes this connection if it stays idle.
    fn idle_deadline(&self) -> Instant {
        (self.last_used + *MYSQL_INACTIVE_CONNECTION_LIFETIME).min(self.expires_at)
    }
}

struct IdleConnections {
    /// Ordered by `last_used` from oldest to newest.
    conns: Vec<PooledConnection>,
    /// When the idle worker next runs [`cleanup_connections`].
    next_cleanup: Instant,
}

/// An active MySQL connection from a [`ConvexMySqlPool`].
///
/// Only a complete operation leaves a connection in the reusable slot.
pub(crate) struct MySqlConnection<'a, RT: Runtime> {
    pool: &'a ConvexMySqlPool<RT>,
    _permit: SemaphorePermit<'a>,
    conn: Option<PooledConnection>,
    // Shutdown waits for all checkouts to finish before draining cancellation requests.
    cancellation: RwLockReadGuard<'a, MySqlCancellationController>,
    labels: Vec<StaticMetricLabel>,
    db_name: &'a str,
    _tracker: ConnectionTracker,
    _timer: Timer<VMHistogramVec>,
}

struct CancelSafeOperation<'a> {
    cancellation: &'a MySqlCancellationController,
    ownership: OperationOwnership<
        'a,
        PooledConnection,
        CancellationReservation,
        MySqlCancellationController,
    >,
}

trait OperationControl<T, R> {
    fn cancel(&self, value: T, reservation: R);

    fn register(&self, value: &T);
}

impl OperationControl<PooledConnection, CancellationReservation> for MySqlCancellationController {
    fn cancel(&self, value: PooledConnection, reservation: CancellationReservation) {
        let _ = MySqlCancellationController::cancel(self, value.conn, reservation);
    }

    fn register(&self, value: &PooledConnection) {
        MySqlCancellationController::register(self, &value.conn);
    }
}

struct OperationOwnership<'a, T, R, C: OperationControl<T, R>> {
    completed: bool,
    cancellation: &'a C,
    value: &'a mut Option<T>,
    reservation: Option<R>,
}

impl<'a, T, R, C: OperationControl<T, R>> OperationOwnership<'a, T, R, C> {
    fn new(value: &'a mut Option<T>, reservation: R, cancellation: &'a C) -> Self {
        assert!(value.is_some(), "cancel-safe operation requires a value");
        Self {
            completed: false,
            cancellation,
            value,
            reservation: Some(reservation),
        }
    }

    fn value(&mut self) -> &mut T {
        self.value
            .as_mut()
            .expect("cancel-safe operation lost its value")
    }

    fn take_for_cancellation(&mut self) -> Option<(T, R)> {
        match (self.value.take(), self.reservation.take()) {
            (Some(value), Some(reservation)) => Some((value, reservation)),
            (None, None) => None,
            _ => panic!("cancel-safe operation value and reservation diverged"),
        }
    }

    fn install(&mut self, value: T, reservation: R) {
        assert!(
            self.value.is_none() && self.reservation.is_none(),
            "cancel-safe operation installed a value while it still owned another value"
        );
        self.cancellation.register(&value);
        *self.value = Some(value);
        self.reservation = Some(reservation);
    }

    fn complete(&mut self) {
        self.completed = true;
    }
}

impl<T, R, C: OperationControl<T, R>> Drop for OperationOwnership<'_, T, R, C> {
    fn drop(&mut self) {
        if !self.completed
            && let Some((value, reservation)) = self.take_for_cancellation()
        {
            self.cancellation.cancel(value, reservation);
        }
    }
}

impl<'a> CancelSafeOperation<'a> {
    async fn begin(
        value: &'a mut Option<PooledConnection>,
        cancellation: &'a MySqlCancellationController,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            value.is_some(),
            "MySQL connection cannot be reused after a canceled operation"
        );
        let reservation = cancellation.reserve().await?;
        Ok(Self {
            cancellation,
            ownership: OperationOwnership::new(value, reservation, cancellation),
        })
    }

    fn value(&mut self) -> &mut Conn {
        &mut self.ownership.value().conn
    }

    fn complete(mut self) {
        self.ownership.complete();
    }

    async fn replace_after_discard(
        &mut self,
        replacement: impl Future<Output = anyhow::Result<PooledConnection>>,
    ) -> anyhow::Result<()> {
        // Keep the slot empty before polling replacement acquisition. If acquisition
        // waits or its caller is canceled, the failed value has already been
        // synchronously discarded.
        let (value, reservation) = self
            .ownership
            .take_for_cancellation()
            .expect("cancel-safe operation lost its cancellation reservation");
        let terminal = self
            .cancellation
            .cancel(value.conn, reservation)
            .wait()
            .await;
        anyhow::ensure!(
            terminal != crate::cancellation::CancellationTerminal::ControlFailure,
            "MySQL server-side cancellation failed"
        );
        let replacement = replacement.await?;
        let replacement_reservation = self.cancellation.reserve().await?;
        self.ownership.install(replacement, replacement_reservation);
        Ok(())
    }
}

fn connection_error_requires_discard(error: &anyhow::Error) -> bool {
    // Retry classification does not establish protocol completion. Row decoding
    // can return a non-operational I/O error without marking the driver
    // disconnected. Server errors are complete responses and can leave the
    // transaction reusable.
    error.is::<DatabaseOperationalError>()
        || error.is::<DatabaseTimeoutError>()
        || matches!(
            error.downcast_ref::<mysql_async::Error>(),
            Some(mysql_async::Error::Io(_))
        )
}

fn connection_result_requires_discard<R>(conn: &Conn, result: &anyhow::Result<R>) -> bool {
    // mysql_async can preserve an ordinary server error while a follow-up
    // protocol action (notably transaction rollback after failed commit) leaves
    // the connection disconnected. The returned error alone is not sufficient
    // to decide whether the server session still needs cancellation.
    conn.is_disconnected()
        || result
            .as_ref()
            .is_err_and(connection_error_requires_discard)
}

struct TransactionConnectionUse<'a> {
    poisoned: &'a mut bool,
}

impl<'a> TransactionConnectionUse<'a> {
    fn begin(poisoned: &'a mut bool) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !*poisoned,
            "MySQL transaction connection cannot be reused after a canceled or incomplete \
             operation"
        );
        *poisoned = true;
        Ok(Self { poisoned })
    }

    fn complete(self) {
        *self.poisoned = false;
    }
}

struct HandledMySqlOperation<R> {
    connection_reusable: bool,
    error_connection_replaced: bool,
    result: anyhow::Result<R>,
}

async fn handle_errors_with_retries<R, RT: Runtime>(
    operation: &mut CancelSafeOperation<'_>,
    pool: &ConvexMySqlPool<RT>,
    mut f: impl AsyncFnMut(&mut Conn) -> anyhow::Result<R>,
    max_retries: u32,
) -> HandledMySqlOperation<R> {
    let mut attempt = 0;
    loop {
        let result = f(operation.value()).await;
        let connection_disconnected = operation.value().is_disconnected();
        let (e, should_retry) = match result {
            Err(e) if e.is::<DatabaseOperationalError>() => (e, attempt < max_retries),
            Err(e) if e.is::<DatabaseTimeoutError>() => {
                // Don't retry here as we want the caller to receive some
                // backpressure.
                // The mysql protocol doesn't support cancellation, so if a
                // query times out on the client, the connection can't be reused
                // until the server responds to the query.
                // So don't return the connection to the pool.
                (e, false)
            },
            // Some mysql_async protocol paths return a driver error rather than
            // the fatal follow-up error that actually disconnected the connection.
            // Do not let recycler disposal replace authenticated server-side
            // cancellation for those paths.
            Err(e) if connection_disconnected || connection_error_requires_discard(&e) => {
                (e, false)
            },
            result => {
                return HandledMySqlOperation {
                    connection_reusable: true,
                    error_connection_replaced: false,
                    result,
                };
            },
        };
        if should_retry {
            tracing::warn!("Retrying after MySQL error: {e:#}")
        } else if connection_error_requires_discard(&e) {
            tracing::warn!("Discarding connection after MySQL error: {e:#}")
        } else {
            // This branch can carry an ordinary server error preserved across
            // a fatal driver cleanup failure. Do not add that raw server
            // message to the new disconnected-state diagnostic.
            tracing::warn!("Discarding disconnected MySQL connection after driver error")
        }
        log_discarded_connection(&pool.cluster_name, DiscardReason::Error);
        if let Err(error) = operation
            .replace_after_discard(pool.create_connection(default_deadline()))
            .await
        {
            return HandledMySqlOperation {
                connection_reusable: false,
                error_connection_replaced: false,
                result: Err(error),
            };
        }
        if should_retry {
            attempt += 1;
            continue;
        } else {
            return HandledMySqlOperation {
                connection_reusable: true,
                error_connection_replaced: true,
                result: Err(e),
            };
        }
    }
}

async fn handle_errors<R, RT: Runtime>(
    operation: &mut CancelSafeOperation<'_>,
    pool: &ConvexMySqlPool<RT>,
    f: impl AsyncFnOnce(&mut Conn) -> anyhow::Result<R>,
) -> HandledMySqlOperation<R> {
    let mut f = Some(f);
    handle_errors_with_retries(
        operation,
        pool,
        async move |conn| f.take().expect("should never retry")(conn).await,
        0, /* max_retries */
    )
    .await
}

impl<RT: Runtime> MySqlConnection<'_, RT> {
    /// Executes multiple statements, separated by semicolons.
    #[fastrace::trace]
    pub async fn execute_many(&mut self, query: &str) -> anyhow::Result<()> {
        log_execute(self.labels.clone());
        let statement = format_mysql_text_protocol(self.db_name, query, vec![], &self.labels)?;
        let mut operation = CancelSafeOperation::begin(&mut self.conn, &self.cancellation).await?;
        let result = handle_errors(&mut operation, self.pool, async move |conn| {
            // Every statement after the first runs only as its result set is
            // consumed, and reports its error only there. Dropping the result
            // instead leaves them pending on the connection, so they run if it
            // happens to be used again and are silently lost if it is not.
            let result = with_timeout(conn.query_iter(statement)).await?;
            with_timeout(result.drop_result()).await?;
            Ok(())
        })
        .await;
        if result.connection_reusable {
            operation.complete();
        }
        result.result
    }

    /// Run a readonly query that returns one or zero results.
    #[fastrace::trace]
    pub async fn query_optional(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<Option<Row>> {
        self.query_optional_with_retries(statement, params, *MYSQL_MAX_QUERY_RETRIES)
            .await
    }

    /// Use when the result must come from the current database session.
    #[fastrace::trace]
    pub async fn query_optional_without_retries(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<Option<Row>> {
        // A new connection cannot establish ownership of an existing session.
        if !self
            .conn
            .as_ref()
            .is_some_and(|conn| !conn.conn.is_disconnected())
        {
            return Err(classify_mysql_error(DriverError::ConnectionClosed.into()));
        }
        self.query_optional_with_retries(statement, params, 0).await
    }

    async fn query_optional_with_retries(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
        max_retries: u32,
    ) -> anyhow::Result<Option<Row>> {
        log_query(self.labels.clone());
        let (statement, prepared_params) = if self.pool.use_prepared_statements {
            (
                format_mysql_binary_protocol(self.db_name, statement)?,
                Some(params),
            )
        } else {
            (
                format_mysql_text_protocol(self.db_name, statement, params, &self.labels)?,
                None,
            )
        };
        let mut operation = CancelSafeOperation::begin(&mut self.conn, &self.cancellation).await?;
        let result = if let Some(params) = prepared_params {
            handle_errors_with_retries(
                &mut operation,
                self.pool,
                async move |conn| with_timeout(conn.exec_first(&statement, params.clone())).await,
                max_retries,
            )
            .await
        } else {
            handle_errors_with_retries(
                &mut operation,
                self.pool,
                async move |conn| with_timeout(conn.query_first(&statement)).await,
                max_retries,
            )
            .await
        };
        if result.connection_reusable {
            operation.complete();
        }
        if let Ok(Some(row)) = &result.result {
            log_query_result(self.labels.clone()).add_row(row);
        }
        result.result
    }

    /// Run a readonly query and collect the results, mapping them with `f`
    #[fastrace::trace]
    pub async fn query_collect<R: Send>(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
        size_hint: usize,
        f: impl Fn(Row) -> anyhow::Result<R> + Send + Sync + 'static,
    ) -> anyhow::Result<Vec<R>> {
        let labels = self.labels.clone();
        log_query(labels.clone());
        let (statement, prepared_params) = if self.pool.use_prepared_statements {
            (
                format_mysql_binary_protocol(self.db_name, statement)?,
                Some(params),
            )
        } else {
            (
                format_mysql_text_protocol(self.db_name, statement, params, &self.labels)?,
                None,
            )
        };
        let mut operation = CancelSafeOperation::begin(&mut self.conn, &self.cancellation).await?;
        let result = if let Some(params) = prepared_params {
            assert_send(handle_errors_with_retries(
                &mut operation,
                self.pool,
                async move |conn| {
                    // The outer cancel-safe owner disconnects this connection if the stream is
                    // canceled or returns an error. The progress counter records incomplete
                    // consumption before ownership is discarded.
                    let progress_counter = query_progress_counter(size_hint, labels.clone());
                    Self::collect_query_stream(
                        with_timeout(
                            conn.exec_stream(&statement, Params::Positional(params.clone())),
                        )
                        .await?,
                        progress_counter,
                        labels.clone(),
                        &f,
                    )
                    .await
                },
                *MYSQL_MAX_QUERY_RETRIES,
            ))
            .await
        } else {
            assert_send(handle_errors_with_retries(
                &mut operation,
                self.pool,
                async move |conn| {
                    let progress_counter = query_progress_counter(size_hint, labels.clone());
                    Self::collect_query_stream(
                        with_timeout(conn.query_stream(&statement)).await?,
                        progress_counter,
                        labels.clone(),
                        &f,
                    )
                    .await
                },
                *MYSQL_MAX_QUERY_RETRIES,
            ))
            .await
        };
        if result.result.is_ok() || result.error_connection_replaced {
            operation.complete();
        }
        result.result
    }

    async fn collect_query_stream<R>(
        stream: impl Stream<Item = mysql_async::Result<Row>>,
        mut progress_counter: ProgressCounter,
        labels: Vec<StaticMetricLabel>,
        f: impl Fn(Row) -> anyhow::Result<R>,
    ) -> anyhow::Result<Vec<R>> {
        let mut result = vec![];
        pin_mut!(stream);
        let mut stats = log_query_result(labels);
        while let Some(row) = with_timeout(stream.try_next()).await? {
            progress_counter.add_processed(1);
            stats.add_row(&row);
            // `f` may be computationally intensive, and
            // `stream.try_next().await` might not yield to tokio if the rows
            // are all available at once. Avoid long poll times by intentionally
            // yielding.
            tokio::task::consume_budget().await;
            result.push(f(row)?);
        }
        progress_counter.complete();
        Ok(result)
    }

    /// Execute a SQL statement, returning the number of rows affected.
    #[fastrace::trace]
    pub async fn exec_iter(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<u64> {
        log_execute(self.labels.clone());
        let (statement, prepared_params) = if self.pool.use_prepared_statements {
            (
                format_mysql_binary_protocol(self.db_name, statement)?,
                Some(params),
            )
        } else {
            (
                format_mysql_text_protocol(self.db_name, statement, params, &self.labels)?,
                None,
            )
        };
        let mut operation = CancelSafeOperation::begin(&mut self.conn, &self.cancellation).await?;
        let result = if let Some(params) = prepared_params {
            handle_errors(&mut operation, self.pool, async move |conn| {
                with_timeout(async {
                    let result = conn
                        .exec_iter(statement, Params::Positional(params))
                        .await?;
                    let affected_rows = result.affected_rows();
                    result.drop_result().await?;
                    Ok(affected_rows)
                })
                .await
            })
            .await
        } else {
            handle_errors(&mut operation, self.pool, async move |conn| {
                with_timeout(async {
                    let result = conn.query_iter(statement).await?;
                    let affected_rows = result.affected_rows();
                    result.drop_result().await?;
                    Ok(affected_rows)
                })
                .await
            })
            .await
        };
        if result.connection_reusable {
            operation.complete();
        }
        result.result
    }

    #[fastrace::trace]
    pub async fn transaction<F, T>(
        &mut self,
        db_cluster_name: &str,
        op: &'static str,
        isolation: Option<IsolationLevel>,
        f: F,
    ) -> anyhow::Result<T>
    where
        F: for<'b> AsyncFnOnce(&'b mut MySqlTransaction<'_>) -> anyhow::Result<T>,
    {
        let timer = begin_transaction_timer(db_cluster_name);
        log_transaction(self.labels.clone());
        let mut operation = CancelSafeOperation::begin(&mut self.conn, &self.cancellation).await?;
        let mut transaction_connection_poisoned = false;
        let result: anyhow::Result<T> = async {
            let mut tx_opts = TxOpts::new();
            tx_opts.with_isolation_level(isolation);
            let inner = with_timeout(operation.value().start_transaction(tx_opts)).await?;
            timer.finish();
            let mut transaction = MySqlTransaction {
                inner,
                use_prepared_statements: self.pool.use_prepared_statements,
                db_name: self.db_name,
                labels: &self.labels,
                connection_poisoned: &mut transaction_connection_poisoned,
            };
            let value = match f(&mut transaction).await {
                Ok(value) => value,
                Err(error) => {
                    // Convex's idle list has no driver recycler to roll back an
                    // abandoned transaction. Never park it while it holds locks.
                    if !*transaction.connection_poisoned {
                        *transaction.connection_poisoned = true;
                        if with_timeout(transaction.inner.rollback()).await.is_ok() {
                            *transaction.connection_poisoned = false;
                        }
                    }
                    return Err(error);
                },
            };
            let timer = commit_timer(db_cluster_name, op);
            transaction.commit().await?;
            timer.finish();
            Ok(value)
        }
        .await;
        let connection_requires_discard = transaction_connection_poisoned
            || connection_result_requires_discard(operation.value(), &result);
        if connection_requires_discard {
            return match result {
                Ok(_) => Err(anyhow::anyhow!(
                    "MySQL transaction connection was left unusable by a canceled or incomplete \
                     operation"
                )),
                Err(error) => Err(error),
            };
        }
        operation.complete();
        result
    }
}

impl<RT: Runtime> Drop for MySqlConnection<'_, RT> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.cancellation.unregister(&conn.conn);
            self.pool.return_connection(conn);
        } else {
            log_discarded_connection(&self.pool.cluster_name, DiscardReason::Dirty);
        }
    }
}

pub(crate) struct MySqlTransaction<'a> {
    inner: mysql_async::Transaction<'a>,
    use_prepared_statements: bool,
    db_name: &'a str,
    labels: &'a [StaticMetricLabel],
    connection_poisoned: &'a mut bool,
}

impl MySqlTransaction<'_> {
    /// Executes the given statement and returns the first row of the first
    /// result set.
    pub async fn exec_first(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<Option<Row>> {
        let (statement, prepared_params) = if self.use_prepared_statements {
            (
                format_mysql_binary_protocol(self.db_name, statement)?,
                Some(params),
            )
        } else {
            (
                format_mysql_text_protocol(self.db_name, statement, params, self.labels)?,
                None,
            )
        };
        let operation = TransactionConnectionUse::begin(self.connection_poisoned)?;
        let future = if let Some(params) = prepared_params {
            self.inner.exec_first(statement, Params::Positional(params))
        } else {
            self.inner.query_first(statement)
        };
        let result = with_timeout(future).await;
        if !connection_result_requires_discard(&self.inner, &result) {
            operation.complete();
        }
        result
    }

    /// Executes the given statement and drops the result.
    pub async fn exec_drop(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<()> {
        let (statement, prepared_params) = if self.use_prepared_statements {
            (
                format_mysql_binary_protocol(self.db_name, statement)?,
                Some(params),
            )
        } else {
            (
                format_mysql_text_protocol(self.db_name, statement, params, self.labels)?,
                None,
            )
        };
        let operation = TransactionConnectionUse::begin(self.connection_poisoned)?;
        let future = if let Some(params) = prepared_params {
            self.inner.exec_drop(statement, Params::Positional(params))
        } else {
            self.inner.query_drop(statement)
        };
        let result = with_timeout(future).await;
        if !connection_result_requires_discard(&self.inner, &result) {
            operation.complete();
        }
        result
    }

    /// Execute a SQL statement, returning the number of rows affected.
    pub async fn exec_iter(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<u64> {
        let (statement, prepared_params) = if self.use_prepared_statements {
            (
                format_mysql_binary_protocol(self.db_name, statement)?,
                Some(params),
            )
        } else {
            (
                format_mysql_text_protocol(self.db_name, statement, params, self.labels)?,
                None,
            )
        };
        let operation = TransactionConnectionUse::begin(self.connection_poisoned)?;
        let result = if let Some(params) = prepared_params {
            with_timeout(async {
                let result = self
                    .inner
                    .exec_iter(statement, Params::Positional(params))
                    .await?;
                let affected_rows = result.affected_rows();
                result.drop_result().await?;
                Ok(affected_rows)
            })
            .await
        } else {
            with_timeout(async {
                let result = self.inner.query_iter(statement).await?;
                let affected_rows = result.affected_rows();
                result.drop_result().await?;
                Ok(affected_rows)
            })
            .await
        };
        if !connection_result_requires_discard(&self.inner, &result) {
            operation.complete();
        }
        result
    }

    /// Executes a raw query using the text protocol, even when the connection
    /// is configured to use prepared statements.
    pub async fn query_drop(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<()> {
        let statement = format_mysql_text_protocol(self.db_name, statement, params, self.labels)?;
        let operation = TransactionConnectionUse::begin(self.connection_poisoned)?;
        let result = with_timeout(self.inner.query_drop(statement)).await;
        if !connection_result_requires_discard(&self.inner, &result) {
            operation.complete();
        }
        result
    }

    /// Like [`Self::query_drop`], returning the number of rows affected.
    pub async fn query_iter(
        &mut self,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<u64> {
        let statement = format_mysql_text_protocol(self.db_name, statement, params, self.labels)?;
        let operation = TransactionConnectionUse::begin(self.connection_poisoned)?;
        let result = with_timeout(async {
            let result = self.inner.query_iter(statement).await?;
            let affected_rows = result.affected_rows();
            result.drop_result().await?;
            Ok(affected_rows)
        })
        .await;
        if !connection_result_requires_discard(&self.inner, &result) {
            operation.complete();
        }
        result
    }

    pub async fn commit(self) -> anyhow::Result<()> {
        let Self {
            inner,
            connection_poisoned,
            ..
        } = self;
        let operation = TransactionConnectionUse::begin(connection_poisoned)?;
        let result = with_timeout(inner.commit()).await;
        if !result
            .as_ref()
            .is_err_and(connection_error_requires_discard)
        {
            operation.complete();
        }
        result
    }
}

/// How long new connections reuse an RDS IAM auth token. RDS rejects a token
/// for new logins 15 minutes after it was minted.
const RDS_IAM_TOKEN_REUSE: Duration = Duration::from_mins(5);

/// Logs new connections in to an RDS endpoint with IAM auth tokens.
struct RdsIamAuth {
    cached_opts: Mutex<Option<RdsIamCachedOpts>>,
}

struct RdsIamCachedOpts {
    opts: Opts,
    minted_at: Instant,
}

impl RdsIamAuth {
    async fn authed_opts(&self, base_opts: &Opts) -> anyhow::Result<Opts> {
        if let Some(cached) = self
            .cached_opts
            .lock()
            .as_ref()
            .filter(|cached| cached.minted_at.elapsed() < RDS_IAM_TOKEN_REUSE)
        {
            return Ok(cached.opts.clone());
        }
        let minted_at = Instant::now();
        let token = aws_utils::rds::get_rds_auth_token(
            base_opts.ip_or_hostname(),
            base_opts.tcp_port(),
            base_opts.user().context("user must be set")?,
        )
        .await?
        .to_string();
        let mut cached_opts = self.cached_opts.lock();
        // Check again to avoid minting new `Opts` objects if there is a race
        if let Some(cached) = cached_opts
            .as_ref()
            .filter(|cached| cached.minted_at.elapsed() < RDS_IAM_TOKEN_REUSE)
        {
            return Ok(cached.opts.clone());
        }
        Ok(cached_opts
            .insert(RdsIamCachedOpts {
                opts: OptsBuilder::from_opts(base_opts.clone())
                    .pass(Some(token))
                    .into(),
                minted_at,
            })
            .opts
            .clone())
    }
}

/// A MySQL connection pool.
pub struct ConvexMySqlPool<RT: Runtime> {
    pub(crate) v6_replica: OnceLock<crate::v6_replica::ReplicaTarget<RT>>,
    opts: Opts,
    /// Set when `opts` is for an RDS endpoint and has no password.
    rds_iam_auth: Option<RdsIamAuth>,
    use_prepared_statements: bool,
    /// Limits the total number of connections that can be handed out
    /// simultaneously.
    semaphore: Semaphore,
    /// Number of connections that exist, whether idle or checked out. Unlike
    /// the permits held on `semaphore`, this excludes connections that are
    /// still being created.
    established: Arc<AtomicUsize>,
    /// Number of `acquire` calls currently waiting on `semaphore`.
    waiters: AtomicUsize,
    connection_rate_limiter: ConnectionRateLimiter,
    connection_id_topology: MySqlConnectionIdTopology,
    cancellation: OnceCell<RwLock<MySqlCancellationController>>,
    /// Shared with the idle worker, which closes connections idle for longer
    /// than [`MYSQL_INACTIVE_CONNECTION_LIFETIME`].
    connections: Arc<Mutex<IdleConnections>>,
    /// Wakes the idle worker when a returned connection must be closed before
    /// [`IdleConnections::next_cleanup`].
    idle_worker_wakeup: Arc<Notify>,
    stats: ConnectionPoolStats,
    // Used for metrics
    cluster_name: String,
    idle_worker: JoinHandle<()>,
    _runtime: PhantomData<fn() -> RT>,
}

// Deriving the cluster name from the URL is a bit hacky, but seems cleaner than
// to pass cluster_name from 7 layers deep just for metric. It is easy to
// confuse those with the url and db_name that are used in the actual queries.
fn derive_cluster_name(url: &Url) -> &str {
    if url.host_str().is_some_and(|s| s.ends_with(".psdb.cloud")) {
        return url.path().trim_start_matches('/');
    }
    let mut cluster_name = url
        .host_str()
        .and_then(|host| host.split('.').next())
        .unwrap_or("");
    if let Some(name) = cluster_name.strip_suffix("-proxy") {
        cluster_name = name;
    }
    cluster_name
}

impl<RT: Runtime> ConvexMySqlPool<RT> {
    pub fn new(
        url: &Url,
        use_prepared_statements: bool,
        require_leader: bool,
    ) -> anyhow::Result<Self> {
        // Replica and administrative endpoints do not inherit the source
        // deployment's assertion about numeric connection identifiers.
        Self::new_with_topology(
            url,
            use_prepared_statements,
            require_leader,
            MySqlConnectionIdTopology::Untrusted,
        )
    }

    pub fn new_with_topology(
        url: &Url,
        use_prepared_statements: bool,
        require_leader: bool,
        connection_id_topology: MySqlConnectionIdTopology,
    ) -> anyhow::Result<Self> {
        let cluster_name = derive_cluster_name(url).to_owned();
        let opts = Opts::from_str(url.as_ref())?;
        let ssl_opts = opts.ssl_opts().cloned();
        let use_rds_iam_auth = opts.pass().is_none()
            && aws_utils::rds::region_from_rds_hostname(opts.ip_or_hostname()).is_some();
        let mut opts = OptsBuilder::from_opts(opts);
        if use_rds_iam_auth {
            // RDS only accepts IAM auth tokens through `mysql_clear_password`.
            opts = opts.enable_cleartext_plugin(true);
        }
        if require_leader {
            opts = opts.after_connect(|conn| {
                async move {
                    let readonly: Option<(bool,)> = conn
                        .query_first("SELECT @@global.innodb_read_only OR @@global.read_only")
                        .await?;
                    let Some((readonly,)) = readonly else {
                        return Err(mysql_async::Error::Other("expected a result".into()));
                    };
                    if readonly {
                        return Err(mysql_async::Error::Other(
                            database_operational_error(anyhow::anyhow!(
                                "Connected to a read-only database"
                            ))
                            .into(),
                        ));
                    }
                    Ok(())
                }
                .boxed()
            });
        }
        // The MYSQL_CA_FILE environment variable implicitly enables TLS unless
        // the URL specifies require_ssl=false
        if let Some(ca_file_path) = env::var_os("MYSQL_CA_FILE")
            && !ca_file_path.is_empty()
            && !url
                .query_pairs()
                .any(|(k, v)| k == "require_ssl" && v == "false")
        {
            let ca_file_path = PathBuf::from(ca_file_path);
            anyhow::ensure!(
                ca_file_path.exists(),
                "MYSQL_CA_FILE does not exist: {}",
                ca_file_path.display()
            );
            let ssl_opts = ssl_opts
                .unwrap_or_default()
                .with_root_certs(vec![ca_file_path.into()]);
            opts = opts.ssl_opts(ssl_opts);
        }
        let opts = Opts::from(opts);
        let rds_iam_auth = if use_rds_iam_auth {
            let user = opts
                .user()
                .context("RDS IAM auth requires a username in the MySQL URL")?;
            anyhow::ensure!(
                opts.ssl_opts().is_some(),
                "RDS IAM auth requires TLS: set require_ssl=true in the MySQL URL or set \
                 MYSQL_CA_FILE"
            );
            tracing::info!("Connecting to {cluster_name} with RDS IAM auth as {user}");
            Some(RdsIamAuth {
                cached_opts: Mutex::new(None),
            })
        } else {
            None
        };
        let connections = Arc::new(Mutex::new(IdleConnections {
            conns: Vec::new(),
            // The idle worker's first cleanup runs as soon as it is spawned.
            next_cleanup: Instant::now(),
        }));
        let idle_worker_wakeup = Arc::new(Notify::new());
        let idle_worker = tokio_spawn(
            "mysql_idle_worker",
            idle_worker(
                Arc::downgrade(&connections),
                idle_worker_wakeup.clone(),
                cluster_name.clone(),
            ),
        );
        Ok(Self {
            v6_replica: OnceLock::new(),
            opts,
            rds_iam_auth,
            use_prepared_statements,
            semaphore: Semaphore::new(*MYSQL_MAX_CONNECTIONS),
            established: Arc::new(AtomicUsize::new(0)),
            waiters: AtomicUsize::new(0),
            connection_rate_limiter: ConnectionRateLimiter::new(),
            connection_id_topology,
            cancellation: OnceCell::new(),
            connections,
            idle_worker_wakeup,
            stats: new_connection_pool_stats(cluster_name.as_str()),
            cluster_name,
            idle_worker,
            _runtime: PhantomData,
        })
    }

    /// Connects to the cluster leader using a Big Brain database URL.
    pub fn connect_cluster(cluster_url: &str, require_ssl: bool) -> anyhow::Result<(Self, String)> {
        let mut url: Url = cluster_url.parse().context("invalid MySQL cluster URL")?;
        anyhow::ensure!(
            !url.username().is_empty(),
            "MySQL cluster URL username must be set"
        );
        let db_name = url.path().trim_start_matches('/').to_string();
        anyhow::ensure!(
            !db_name.is_empty(),
            "MySQL cluster URL must contain a database name"
        );
        if require_ssl {
            url.query_pairs_mut().append_pair("require_ssl", "true");
        }
        url.query_pairs_mut()
            .append_pair("enable_cleartext_plugin", "true");
        let pool = Self::new(
            &url,
            *DATABASE_USE_PREPARED_STATEMENTS,
            true, /* require_leader */
        )?;
        Ok((pool, db_name))
    }

    /// Assumes that we already have a semaphore permit
    async fn get_connection_internal(&self, deadline: Instant) -> anyhow::Result<PooledConnection> {
        {
            let mut idle = self.connections.lock();
            // Always reuse the newest connection
            while let Some(conn) = idle.conns.pop() {
                if conn.is_expired() {
                    log_discarded_connection(&self.cluster_name, DiscardReason::Expired);
                    continue;
                }
                return Ok(conn);
            }
        }
        // box this since it is less common
        Box::pin(self.create_connection(deadline)).await
    }

    async fn connection_opts(&self) -> anyhow::Result<Opts> {
        match &self.rds_iam_auth {
            Some(auth) => auth
                .authed_opts(&self.opts)
                .await
                .map_err(database_operational_error),
            None => Ok(self.opts.clone()),
        }
    }

    async fn cancellation_controller(
        &self,
    ) -> anyhow::Result<RwLockReadGuard<'_, MySqlCancellationController>> {
        let controller = self
            .cancellation
            .get_or_try_init(|| async {
                // Derive the dedicated control pool from the same TLS, authentication
                // and leader settings as the data pool. Only trusted mode connects.
                let opts = self.connection_opts().await?;
                let control_opts = PoolOpts::new()
                    .with_constraints(PoolConstraints::new(1, 1).unwrap())
                    .with_reset_connection(false);
                let control_pool = Pool::new(OptsBuilder::from_opts(opts).pool_opts(control_opts));
                anyhow::Ok(RwLock::new(MySqlCancellationController::new(
                    control_pool,
                    *MYSQL_MAX_CONNECTIONS,
                    self.cluster_name.clone(),
                    self.connection_id_topology,
                )))
            })
            .await?
            .read()
            .await;
        anyhow::ensure!(
            !self.semaphore.is_closed(),
            "ConvexMySqlPool has been shut down"
        );
        // Establish the control generation before opening any data transport.
        controller.initialize().await?;
        Ok(controller)
    }

    #[fastrace::trace]
    async fn create_connection(&self, deadline: Instant) -> anyhow::Result<PooledConnection> {
        self.connection_rate_limiter
            .run(&self.cluster_name, deadline, || async {
                // A guard also counts attempts abandoned by a caller's timeout,
                // such as `acquire`'s, which expires before this one after
                // waiting for a permit.
                let failed =
                    scopeguard::guard((), |()| log_connection_create_failed(&self.cluster_name));
                let opts = self.connection_opts().await?;
                let conn = tokio::time::timeout(*MYSQL_CONNECT_TIMEOUT, Conn::new(opts))
                    .await
                    .map_err(|_| database_timeout_error("MySQL"))?
                    .map_err(classify_mysql_error)?;
                ScopeGuard::into_inner(failed);
                Ok(PooledConnection::new(conn, &self.established))
            })
            .await
    }

    pub(crate) async fn acquire<'a>(
        &'a self,
        name: &'static str,
        db_name: &'a str,
    ) -> anyhow::Result<MySqlConnection<'a, RT>> {
        let pool_get_timer = get_connection_timer(&self.cluster_name);
        let deadline = default_deadline();
        let conn = with_anyhow_timeout(async {
            let permit = {
                struct WaiterGuard<'a>(&'a AtomicUsize);
                impl Drop for WaiterGuard<'_> {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, Ordering::Relaxed);
                    }
                }
                self.waiters.fetch_add(1, Ordering::Relaxed);
                let _waiting = WaiterGuard(&self.waiters);
                self.semaphore
                    .acquire()
                    .trace_if_pending("mysql_semaphore_acquire")
                    .await
                    .context("ConvexMySqlPool has been shut down")
                    .map_err(database_operational_error)?
            };
            let cancellation = self.cancellation_controller().await?;
            let conn = self.get_connection_internal(deadline).await?;
            cancellation.register(&conn.conn);
            anyhow::Ok((permit, conn, cancellation))
        })
        .trace_if_pending(func_path!()) // only trace if slow
        .await;
        pool_get_timer.finish(conn.is_ok());
        let (permit, conn, cancellation) = conn?;
        Ok(MySqlConnection {
            pool: self,
            _permit: permit,
            conn: Some(conn),
            cancellation,
            labels: vec![
                StaticMetricLabel::new("name", name),
                StaticMetricLabel::new("cluster_name", self.cluster_name.clone()),
            ],
            db_name,
            _tracker: ConnectionTracker::new(&self.stats),
            _timer: connection_lifetime_timer(name, &self.cluster_name),
        })
    }

    /// Runs a read-only query that returns one or zero rows, retrying on
    /// operational errors.
    ///
    /// The statement runs against the URL's default database and must not
    /// use `@db_name`. `name` is used for metrics.
    ///
    /// # Panics
    ///
    /// With prepared statements disabled, only `NULL`, `Bytes`, `Int`, and
    /// `UInt` parameters are supported. `Float`, `Double`, `Date`, and `Time`
    /// parameters panic.
    pub async fn query_optional(
        &self,
        name: &'static str,
        statement: &str,
        params: Vec<MySqlValue>,
    ) -> anyhow::Result<Option<Row>> {
        self.acquire(name, "")
            .await?
            .query_optional(statement, params)
            .await
    }

    /// Runs a read-only query and maps each row with `f`, retrying on
    /// operational errors.
    ///
    /// The statement runs against the URL's default database and must not
    /// use `@db_name`. `name` is used for metrics.
    ///
    /// # Panics
    ///
    /// With prepared statements disabled, only `NULL`, `Bytes`, `Int`, and
    /// `UInt` parameters are supported. `Float`, `Double`, `Date`, and `Time`
    /// parameters panic.
    pub async fn query_collect<R: Send>(
        &self,
        name: &'static str,
        statement: &str,
        params: Vec<MySqlValue>,
        f: impl Fn(Row) -> anyhow::Result<R> + Send + Sync + 'static,
    ) -> anyhow::Result<Vec<R>> {
        self.acquire(name, "")
            .await?
            .query_collect(statement, params, 0 /* size_hint */, f)
            .await
    }

    /// Executes one or more statements, separated by semicolons, using the
    /// text protocol.
    ///
    /// The statements run against the URL's default database and must not
    /// use `@db_name` or `?`. `name` is used for metrics.
    pub async fn execute(&self, name: &'static str, statement: &str) -> anyhow::Result<()> {
        self.acquire(name, "").await?.execute_many(statement).await
    }

    fn return_connection(&self, mut conn: PooledConnection) {
        if conn.is_expired() {
            log_discarded_connection(&self.cluster_name, DiscardReason::Expired);
            return;
        }
        conn.last_used = Instant::now();
        let mut idle = self.connections.lock();
        // don't return connections to a closed pool
        if !self.semaphore.is_closed() {
            let deadline = conn.idle_deadline();
            idle.conns.push(conn);
            log_connection_returned_to_pool(&self.cluster_name);
            if deadline < idle.next_cleanup {
                idle.next_cleanup = deadline;
                self.idle_worker_wakeup.notify_one();
            }
        }
    }

    pub fn cluster_name(&self) -> &str {
        &self.cluster_name
    }

    /// Set before opening deployments: each writer keeps its initial target
    /// for its lifetime.
    pub fn set_v6_replica(&self, target: crate::V6ReplicaTarget<RT>) -> anyhow::Result<()> {
        self.v6_replica
            .set(target)
            .ok()
            .context("V6 replica target is already set")
    }

    /// Report gauges with information about the MySQL pool.
    /// Note that this only makes sense if there is a single pool for this
    /// cluster in this process.
    pub fn log_pool_metrics(&self) {
        let idle = self.connections.lock().conns.len();
        crate::metrics::log_pool_metrics(
            &self.cluster_name,
            idle,
            self.established.load(Ordering::Relaxed),
            self.waiters.load(Ordering::Relaxed),
        );
    }

    /// Disconnects all pooled connections and makes further `acquire` calls
    /// fail.
    pub async fn shutdown(&self) -> anyhow::Result<()> {
        tracing::info!("Shutting down ConvexMySqlPool");
        self.semaphore.close();
        self.idle_worker.abort();
        let connections = mem::take(&mut self.connections.lock().conns);
        let data_result =
            future::try_join_all(connections.into_iter().map(|c| c.conn.disconnect())).await;
        if let Some(controller) = self.cancellation.get() {
            controller.write().await.shutdown().await?;
        }
        data_result?;
        Ok(())
    }
}

impl<RT: Runtime> Drop for ConvexMySqlPool<RT> {
    fn drop(&mut self) {
        // Dropping the idle connections disconnects them in the background.
        tracing::info!("ConvexMySqlPool dropped");
        self.idle_worker.abort();
    }
}

async fn idle_worker(
    connections: Weak<Mutex<IdleConnections>>,
    wakeup: Arc<Notify>,
    cluster_name: String,
) {
    loop {
        let next_cleanup = if let Some(connections) = connections.upgrade() {
            cleanup_connections(&connections, &cluster_name)
        } else {
            break;
        };
        // Either outcome means it is time to clean up again.
        let _ = tokio::time::timeout_at(next_cleanup, wakeup.notified()).await;
    }
}

/// Closes connections that are idle for too long or past their maximum
/// lifetime. Schedules and returns the next cleanup, for when the next
/// remaining connection needs to be closed.
fn cleanup_connections(connections: &Mutex<IdleConnections>, cluster_name: &str) -> Instant {
    let mut idle = connections.lock();
    idle.conns.retain(|c| {
        let reason = if c.is_expired() {
            DiscardReason::Expired
        } else if c.last_used.elapsed() >= *MYSQL_INACTIVE_CONNECTION_LIFETIME {
            DiscardReason::Idle
        } else {
            return true;
        };
        log_discarded_connection(cluster_name, reason);
        false
    });
    idle.next_cleanup = idle
        .conns
        .iter()
        .map(PooledConnection::idle_deadline)
        .min()
        .unwrap_or_else(|| Instant::now() + *MYSQL_INACTIVE_CONNECTION_LIFETIME);
    idle.next_cleanup
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::{
        classify_mysql_error,
        connection_error_requires_discard,
        DatabaseOperationalError,
        OperationControl,
        OperationOwnership,
        TransactionConnectionUse,
    };

    #[test]
    fn non_operational_io_error_requires_discard_without_becoming_retryable() {
        for kind in [std::io::ErrorKind::InvalidData, std::io::ErrorKind::Other] {
            let error =
                classify_mysql_error(std::io::Error::new(kind, "invalid row packet").into())
                    .context("reading a result row");
            assert!(!error.is::<DatabaseOperationalError>());
            assert!(connection_error_requires_discard(&error));
        }

        let server_error =
            classify_mysql_error(mysql_async::Error::Server(mysql_async::ServerError {
                code: 1062,
                message: "duplicate key".to_owned(),
                state: "23000".to_owned(),
            }));
        assert!(!connection_error_requires_discard(&server_error));
    }

    #[derive(Default)]
    struct RecordingOperationControl {
        cancellations: Mutex<Vec<(u64, u64)>>,
        registrations: Mutex<Vec<u64>>,
    }

    impl OperationControl<u64, u64> for RecordingOperationControl {
        fn cancel(&self, value: u64, reservation: u64) {
            self.cancellations
                .lock()
                .unwrap()
                .push((value, reservation));
        }

        fn register(&self, value: &u64) {
            self.registrations.lock().unwrap().push(*value);
        }
    }

    #[test]
    fn incomplete_operation_drop_cancels_once_and_removes_owned_value() {
        let control = RecordingOperationControl::default();
        let mut value = Some(1);
        {
            let _ownership = OperationOwnership::new(&mut value, 10, &control);
        }

        assert_eq!(value, None);
        assert_eq!(*control.cancellations.lock().unwrap(), vec![(1, 10)]);
    }

    #[test]
    fn replacement_is_registered_only_when_installed_with_reservation() {
        let control = RecordingOperationControl::default();
        let mut value = Some(1);
        {
            let mut ownership = OperationOwnership::new(&mut value, 10, &control);

            assert_eq!(ownership.take_for_cancellation(), Some((1, 10)));
            assert!(ownership.value.is_none());
            assert!(control.registrations.lock().unwrap().is_empty());
            ownership.install(2, 20);
            assert_eq!(*ownership.value(), 2);
            ownership.complete();
        }
        assert_eq!(value, Some(2));
        assert_eq!(*control.registrations.lock().unwrap(), vec![2]);
        assert!(control.cancellations.lock().unwrap().is_empty());
    }

    #[test]
    fn cancellation_take_cannot_discard_the_same_value_twice() {
        let control = RecordingOperationControl::default();
        let mut value = Some(1);
        let mut ownership = OperationOwnership::new(&mut value, 10, &control);

        assert_eq!(ownership.take_for_cancellation(), Some((1, 10)));
        assert_eq!(ownership.take_for_cancellation(), None);
        drop(ownership);
        assert!(control.cancellations.lock().unwrap().is_empty());
    }

    #[test]
    fn failed_replacement_reservation_leaves_ownership_empty_and_unregistered() {
        let control = RecordingOperationControl::default();
        let mut value = Some(1);
        {
            let mut ownership = OperationOwnership::new(&mut value, 10, &control);
            assert_eq!(ownership.take_for_cancellation(), Some((1, 10)));
            let _replacement_acquired_before_failed_reservation = 2;
        }
        assert_eq!(value, None);
        assert!(control.registrations.lock().unwrap().is_empty());
        assert!(control.cancellations.lock().unwrap().is_empty());
    }

    #[test]
    fn poisoned_transaction_operation_prevents_reuse() {
        let mut poisoned = false;
        {
            let _operation = TransactionConnectionUse::begin(&mut poisoned).unwrap();
        }
        assert!(poisoned);
        assert!(TransactionConnectionUse::begin(&mut poisoned).is_err());
    }

    #[test]
    fn completed_transaction_operation_allows_reuse() {
        let mut poisoned = false;
        TransactionConnectionUse::begin(&mut poisoned)
            .unwrap()
            .complete();
        assert!(!poisoned);
        assert!(TransactionConnectionUse::begin(&mut poisoned).is_ok());
    }

    #[tokio::test]
    #[ignore = "requires MYSQL_CANCELLATION_TEST_URL pointing directly at an isolated MySQL server"]
    async fn cancellation_releases_blocked_session_before_lock_owner() -> anyhow::Result<()> {
        use std::time::Duration;

        use mysql_async::{
            prelude::Queryable,
            Conn,
            Opts,
        };
        use runtime::prod::ProdRuntime;
        use tokio::time::{
            sleep,
            timeout,
        };

        use super::{
            ConvexMySqlPool,
            MySqlConnectionIdTopology,
        };

        let url = std::env::var("MYSQL_CANCELLATION_TEST_URL")?;
        let mut owner = Conn::new(Opts::from_url(&url)?).await?;
        let pool = ConvexMySqlPool::<ProdRuntime>::new_with_topology(
            &url.parse()?,
            true,
            false,
            MySqlConnectionIdTopology::TrustedSingleNamespace,
        )?;
        let mut client = pool.acquire("cancel_waiter", "").await?;
        let id = client.conn.as_ref().unwrap().conn.id();
        let lock = format!("convex-cancel-{}", owner.id());
        let acquired: Option<u32> = owner.exec_first("SELECT GET_LOCK(?, 0)", (&lock,)).await?;
        assert_eq!(acquired, Some(1));

        // Do not infer server-side cancellation from the client timeout. Observe
        // the exact session waiting, then disappearing with the lock still held.
        let session = format!("SELECT STATE FROM information_schema.processlist WHERE id = {id}");
        let waiting = async {
            loop {
                let state: Option<String> = owner.query_first(&session).await?;
                if state.as_deref() == Some("User lock") {
                    return anyhow::Ok(());
                }
                sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = client.query_optional("SELECT GET_LOCK(?, 30)", vec![lock.into()]) => {
                anyhow::bail!("waiter ended early: {result:?}");
            },
            result = timeout(Duration::from_secs(5), waiting) => result??,
        }
        assert!(client.conn.is_none());
        drop(client);
        timeout(Duration::from_secs(5), async {
            while owner.query_first::<String, _>(&session).await?.is_some() {
                sleep(Duration::from_millis(10)).await;
            }
            anyhow::Ok(())
        })
        .await??;
        assert!(pool
            .query_optional("after_cancel", "SELECT 1", vec![])
            .await?
            .is_some());
        pool.shutdown().await?;
        owner.disconnect().await?;
        Ok(())
    }
}
