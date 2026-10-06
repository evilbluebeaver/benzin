/// Options used when starting a transaction.
///
/// Use [`TransactionOptions::builder`] to configure non-default options.
///
/// ```
/// use benzin::{IsolationLevel, TransactionOptions};
///
/// let options = TransactionOptions::builder()
///     .isolation_level(IsolationLevel::Serializable)
///     .read_only(true)
///     .build();
/// ```
#[cfg_attr(not(any(feature = "mysql", feature = "postgres")), allow(dead_code))]
#[derive(Debug, Clone, Copy, Default)]
pub struct TransactionOptions {
    /// The transaction isolation level.
    pub(crate) isolation_level: Option<IsolationLevel>,
    /// Whether the transaction is read only.
    pub(crate) read_only: bool,
    /// Whether the transaction is deferred.
    pub(crate) deferred: bool,
}

impl TransactionOptions {
    /// Creates a builder for transaction options.
    pub fn builder() -> TransactionOptionsBuilder {
        TransactionOptionsBuilder::default()
    }
}

/// A builder for [`TransactionOptions`].
///
/// All options default to the database driver's default behavior.
#[derive(Debug, Clone, Copy, Default)]
pub struct TransactionOptionsBuilder {
    isolation_level: Option<IsolationLevel>,
    read_only: bool,
    deferred: bool,
}

impl TransactionOptionsBuilder {
    /// Sets the transaction isolation level.
    pub fn isolation_level(mut self, isolation_level: IsolationLevel) -> Self {
        self.isolation_level = Some(isolation_level);
        self
    }

    /// Sets whether the transaction is read only.
    pub fn read_only(mut self, read_only: bool) -> Self {
        self.read_only = read_only;
        self
    }

    /// Sets whether the transaction is deferred.
    ///
    /// This option is only supported by PostgreSQL. MySQL returns an error when
    /// starting a deferred transaction.
    pub fn deferred(mut self, deferred: bool) -> Self {
        self.deferred = deferred;
        self
    }

    /// Builds the transaction options.
    pub fn build(self) -> TransactionOptions {
        TransactionOptions {
            isolation_level: self.isolation_level,
            read_only: self.read_only,
            deferred: self.deferred,
        }
    }
}

/// A database-independent transaction isolation level.
#[derive(Debug, Clone, Copy)]
pub enum IsolationLevel {
    /// Allows dirty reads.
    ReadUncommitted,
    /// Prevents dirty reads.
    ReadCommitted,
    /// Ensures repeated reads observe the same data.
    RepeatableRead,
    /// Provides the strongest transaction isolation.
    Serializable,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_transaction_options() {
        let options = TransactionOptions::builder()
            .isolation_level(IsolationLevel::Serializable)
            .read_only(true)
            .deferred(true)
            .build();

        assert!(matches!(
            options.isolation_level,
            Some(IsolationLevel::Serializable)
        ));
        assert!(options.read_only);
        assert!(options.deferred);
    }
}
