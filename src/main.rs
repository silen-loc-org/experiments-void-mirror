use actix_web::{App, HttpResponse, HttpServer, Responder, get};

#[get("/up")]
async fn up() -> impl Responder {
    HttpResponse::Ok()
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {

    
    HttpServer::new(|| App::new().service(up))
        .bind(("127.0.0.1", 9180))?
        .run()
        .await
}
