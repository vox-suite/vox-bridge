mod audio;
mod channels;
mod local;
mod state;

use actix_web::{App, HttpResponse, HttpServer, web};
use dotenv::dotenv;
use std::env;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    dotenv().ok();

    let database_url = env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let db = vox_db::create_pool(&database_url, local::PG_MAX_CONNECTION)
        .await
        .map_err(std::io::Error::other)?;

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

async fn ready(state: web::Data<state::AppState>) -> HttpResponse {
    match tokio::time::timeout(std::time::Duration::from_secs(2), state.db.get()).await {
        Ok(Ok(_)) => HttpResponse::Ok().finish(),
        _ => HttpResponse::ServiceUnavailable().finish(),
    }
}
