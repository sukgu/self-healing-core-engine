use actix_web::{web, App, HttpServer, HttpResponse, Responder};
use serde::{Serialize, Deserialize};
use uuid::Uuid;
use std::collections::HashMap;
use std::sync::Mutex;
use rusqlite::{params, Connection, Result as SqlResult};

#[derive(Debug, Serialize, Deserialize, Clone)]
struct ElementFingerprint {
    id: Uuid,
    attributes: HashMap<String, String>,
    selectors: Vec<String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct HealRequest {
    failed_selector: String,
    context: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct HealResponse {
    healed_selector: Option<String>,
    confidence: f32,
    details: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct RegisterRequest {
    fingerprint: ElementFingerprint,
}

struct AppState {
    repository: Mutex<HashMap<String, ElementFingerprint>>,
    db_conn: Mutex<Connection>,
}

impl AppState {
    // Load all fingerprints from SQLite into in-memory cache
    fn load_from_db(&self) -> SqlResult<()> {
        let conn = self.db_conn.lock().unwrap();
        let mut stmt = conn.prepare("SELECT id, attributes, selectors FROM fingerprints")?;
        let repo = &mut self.repository.lock().unwrap();

        let rows = stmt.query_map([], |row| {
            let id_str: String = row.get(0)?;
            let attributes_json: String = row.get(1)?;
            let selectors_json: String = row.get(2)?;

            let id = Uuid::parse_str(&id_str).unwrap();
            let attributes: HashMap<String, String> = serde_json::from_str(&attributes_json).unwrap();
            let selectors: Vec<String> = serde_json::from_str(&selectors_json).unwrap();

            Ok(ElementFingerprint { id, attributes, selectors })
        })?;

        for fp_res in rows {
            let fp = fp_res?;
            let key = format!(
                "{}:{}",
                fp.attributes.get("page_url").unwrap_or(&"".to_string()),
                fp.selectors.first().unwrap_or(&"".to_string())
            );
            repo.insert(key, fp);
        }
        Ok(())
    }

    // Insert or update fingerprint in SQLite
    fn upsert_fingerprint(&self, fp: &ElementFingerprint) -> SqlResult<()> {
        let conn = self.db_conn.lock().unwrap();
        conn.execute(
            "INSERT INTO fingerprints (id, attributes, selectors) VALUES (?1, ?2, ?3)
             ON CONFLICT(id) DO UPDATE SET attributes=excluded.attributes, selectors=excluded.selectors",
            params![
                fp.id.to_string(),
                serde_json::to_string(&fp.attributes).unwrap(),
                serde_json::to_string(&fp.selectors).unwrap(),
            ],
        )?;
        Ok(())
    }
}

// Heal selector by checking fallback selectors and attributes
async fn heal_selector(data: web::Data<AppState>, req: web::Json<HealRequest>) -> impl Responder {
    let repo = data.repository.lock().unwrap();

    // Try fallback selectors if failed selector exists
    for (_key, fp) in repo.iter() {
        if fp.selectors.contains(&req.failed_selector) {
            let idx = fp.selectors.iter().position(|s| s == &req.failed_selector).unwrap();
            if idx + 1 < fp.selectors.len() {
                return HttpResponse::Ok().json(HealResponse {
                    healed_selector: Some(fp.selectors[idx + 1].clone()),
                    confidence: 0.85,
                    details: "Used fallback selector".to_string(),
                });
            }
        }
    }

    // Try matching by attribute like text from context
    for (_key, fp) in repo.iter() {
        if let Some(text) = req.context.get("text") {
            if fp.attributes.get("text") == Some(text) {
                return HttpResponse::Ok().json(HealResponse {
                    healed_selector: fp.selectors.get(0).cloned(),
                    confidence: 0.65,
                    details: "Matched by attribute".to_string(),
                });
            }
        }
    }

    // No healing possible
    HttpResponse::Ok().json(HealResponse {
        healed_selector: None,
        confidence: 0.0,
        details: "No healing found".to_string(),
    })
}

// Register fingerprint: update in-memory and persist to SQLite
async fn register_fingerprint(data: web::Data<AppState>, req: web::Json<RegisterRequest>) -> impl Responder {
    let mut repo = data.repository.lock().unwrap();

    let key = format!(
        "{}:{}",
        req.fingerprint.attributes.get("page_url").unwrap_or(&"".to_string()),
        req.fingerprint.selectors.first().unwrap_or(&"".to_string())
    );

    repo.insert(key.clone(), req.fingerprint.clone());

    if let Err(e) = data.upsert_fingerprint(&req.fingerprint) {
        eprintln!("Failed to persist fingerprint to DB: {e}");
        return HttpResponse::InternalServerError().body("DB write failed");
    }

    HttpResponse::Ok().body("Fingerprint registered and persisted")
}

// Return all fingerprints in repo as JSON array
async fn get_all_fingerprints(data: web::Data<AppState>) -> impl Responder {
    let repo = data.repository.lock().unwrap();
    let all: Vec<ElementFingerprint> = repo.values().cloned().collect();
    HttpResponse::Ok().json(all)
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // Open or create SQLite database file
    let conn = Connection::open("fingerprints.db").expect("Failed to open SQLite DB");

    // Create table if missing
    conn.execute(
        "CREATE TABLE IF NOT EXISTS fingerprints (
            id TEXT PRIMARY KEY,
            attributes TEXT NOT NULL,
            selectors TEXT NOT NULL
        )",
        [],
    ).expect("Failed to create fingerprints table");

    let app_state = web::Data::new(AppState {
        repository: Mutex::new(HashMap::new()),
        db_conn: Mutex::new(conn),
    });

    // Load existing fingerprints into memory
    app_state.load_from_db().expect("Failed to load fingerprints from DB");

    HttpServer::new(move || {
        App::new()
            .app_data(app_state.clone())
            .route("/heal-selector", web::post().to(heal_selector))
            .route("/register-fingerprint", web::post().to(register_fingerprint))
            .route("/all-fingerprints", web::get().to(get_all_fingerprints))
    })
    .bind(("127.0.0.1", 8080))?
    .run()
    .await
}
