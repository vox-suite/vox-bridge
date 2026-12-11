use actix_web::web;

mod twilio;

pub fn channels_routes(cfg: &mut web::ServiceConfig) {
    cfg.service(twilio::media::desktop_voice_websocket);
    cfg.service(
        web::scope("/twilio")
            .service(twilio::webhook::post_twilio_voice)
            .service(twilio::media::twilio_media_websocket),
    );
}
