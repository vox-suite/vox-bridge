mod audio;
mod channels;
mod local;
mod state;

use actix_web::{App, HttpResponse, HttpServer, web};
use diesel::ConnectionError;
use diesel_async::{
    AsyncPgConnection,
    pooled_connection::{AsyncDieselConnectionManager, ManagerConfig},
};
use dotenv::dotenv;
use std::env;
use tokio_postgres::config::SslMode;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    dotenv().ok();

    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let db = database_pool(&database_url).await?;

    let app_state = web::Data::new(state::init_actix_app_state(db));
    let bind =
        env::var("VOX_BRIDGE_BIND").unwrap_or_else(|_| format!("127.0.0.1:{}", local::SERVE_PORT));

    HttpServer::new(move || {
        App::new()
            .app_data(app_state.clone())
            .route("/health/ready", web::get().to(ready))
            .configure(channels::channels_routes)
    })
    .bind(bind)?
    .run()
    .await
}

async fn database_pool(database_url: &str) -> std::io::Result<vox_db::PgPool> {
    let Some(ca_path) = env::var_os("VOX_POSTGRES_CA_FILE").filter(|path| !path.is_empty()) else {
        return vox_db::create_pool(database_url, local::PG_MAX_CONNECTION)
            .await
            .map_err(std::io::Error::other);
    };
    let certificate = native_tls::Certificate::from_pem(&std::fs::read(ca_path)?)
        .map_err(std::io::Error::other)?;
    let tls = native_tls::TlsConnector::builder()
        .add_root_certificate(certificate)
        .build()
        .map_err(std::io::Error::other)?;
    let mut config: tokio_postgres::Config = database_url.parse().map_err(std::io::Error::other)?;
    config.ssl_mode(SslMode::Require);
    let mut manager_config = ManagerConfig::default();
    manager_config.custom_setup = Box::new(move |_| {
        let config = config.clone();
        let tls = postgres_native_tls::MakeTlsConnector::new(tls.clone());
        Box::pin(async move {
            let (client, connection) = config
                .connect(tls)
                .await
                .map_err(|err| ConnectionError::BadConnection(err.to_string()))?;
            AsyncPgConnection::try_from_client_and_connection(client, connection).await
        })
    });
    vox_db::PgPool::builder()
        .max_size(local::PG_MAX_CONNECTION)
        .build(AsyncDieselConnectionManager::new_with_config(
            database_url,
            manager_config,
        ))
        .await
        .map_err(std::io::Error::other)
}

async fn ready(state: web::Data<state::AppState>) -> HttpResponse {
    match tokio::time::timeout(std::time::Duration::from_secs(2), state.db.get()).await {
        Ok(Ok(_)) => HttpResponse::Ok().finish(),
        _ => HttpResponse::ServiceUnavailable().finish(),
    }
}
