//! Signing clients in. The proxy keeps no passwords: Postgres checks each client's own, on a connection the
//! proxy opens as that client to the proxy's database, and the client's watches run as the user it signed in as.

use tokio_postgres::config::Host;
use tokio_postgres::{Client, Config, NoTls};

/// The proxy's database, and how to reach it as a client.
#[derive(Clone)]
pub struct Auth {
    base: Config,
    /// The database every client signs in to: the one the proxy's executors and change feed use.
    pub database: String,
    /// The user the proxy's own connections sign in as.
    pub own_user: String,
}

#[derive(Debug)]
pub enum SignInError {
    /// Postgres asked for a password and none was given.
    NeedsPassword,
    /// Postgres refused the sign-in, or could not be reached: a SQLSTATE and a message for the client.
    Refused { code: String, message: String },
}

impl Auth {
    /// Reads the database and user the proxy's own URL signs in as.
    pub async fn new(pg_url: &str) -> Result<Auth, String> {
        let base: Config = pg_url
            .parse()
            .map_err(|e| format!("invalid --pg URL: {e}"))?;
        let (client, connection) = base
            .connect(NoTls)
            .await
            .map_err(|e| format!("postgres connect failed: {e}"))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let row = client
            .query_one("SELECT current_user::text, current_database()::text", &[])
            .await
            .map_err(|e| format!("postgres connect failed: {e}"))?;
        Ok(Auth {
            base,
            own_user: row.get(0),
            database: row.get(1),
        })
    }

    /// An `Auth` whose Postgres nobody answers, for tests of what comes after a sign-in.
    #[cfg(test)]
    pub(crate) fn unreachable() -> Auth {
        Auth {
            base: "postgres://postgres@127.0.0.1:1/postgres".parse().unwrap(),
            database: "postgres".to_string(),
            own_user: "postgres".to_string(),
        }
    }

    /// The proxy's own connection settings, as `user` and with only the password given: never the proxy's.
    fn config_for(&self, user: &str, password: Option<&str>) -> Config {
        let mut c = Config::new();
        c.user(user);
        if let Some(p) = password {
            c.password(p);
        }
        c.dbname(&self.database);
        for host in self.base.get_hosts() {
            match host {
                Host::Tcp(h) => {
                    c.host(h);
                }
                #[cfg(unix)]
                Host::Unix(path) => {
                    c.host_path(path);
                }
            }
        }
        for addr in self.base.get_hostaddrs() {
            c.hostaddr(*addr);
        }
        for port in self.base.get_ports() {
            c.port(*port);
        }
        if let Some(options) = self.base.get_options() {
            c.options(options);
        }
        if let Some(timeout) = self.base.get_connect_timeout() {
            c.connect_timeout(*timeout);
        }
        c.application_name("kyber-proxy");
        c
    }

    /// Signs `user` in to the proxy's database, giving `password` if Postgres asks for one. The connection is the
    /// client's own: Postgres runs what it sends as that user.
    pub async fn sign_in(&self, user: &str, password: Option<&str>) -> Result<Client, SignInError> {
        match self.config_for(user, password).connect(NoTls).await {
            Ok((client, connection)) => {
                tokio::spawn(async move {
                    let _ = connection.await;
                });
                Ok(client)
            }
            Err(e) => {
                // tokio-postgres says only "invalid configuration", with what was missing as its source.
                let mut message = e.to_string();
                let mut source = std::error::Error::source(&e);
                while let Some(cause) = source {
                    message = format!("{message}: {cause}");
                    source = cause.source();
                }
                if let Some(db) = e.as_db_error() {
                    Err(SignInError::Refused {
                        code: db.code().code().to_string(),
                        message: db.message().to_string(),
                    })
                } else if password.is_none() && message.contains("password missing") {
                    Err(SignInError::NeedsPassword)
                } else {
                    Err(SignInError::Refused {
                        code: "08006".to_string(),
                        message: format!("kyber-proxy could not sign in to Postgres: {message}"),
                    })
                }
            }
        }
    }
}
