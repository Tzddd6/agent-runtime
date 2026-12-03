use base64::{Engine, engine::general_purpose::STANDARD};
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, codecs::jpeg::JpegEncoder};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, io::Cursor, path::Path, sync::LazyLock};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub struct AttachmentStore {
    db: Connection,
}

pub struct AttachmentContext {
    pub references: Value,
    images: Vec<Value>,
    hashes: Vec<(String, Option<String>)>,
}

impl AttachmentContext {
    pub fn fingerprint(&self) -> Option<String> {
        (!self.is_empty())
            .then(|| digest(json!([self.references, self.hashes]).to_string().as_bytes()))
    }

    pub fn is_empty(&self) -> bool {
        self.references["attachments"]
            .as_array()
            .is_none_or(Vec::is_empty)
    }

    pub fn model_content(&self, text: String) -> Value {
        if self.images.is_empty() {
            return json!(text);
        }
        let mut parts = vec![json!({"type":"text","text":text})];
        parts.extend(self.images.iter().cloned());
        json!(parts)
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn check_text(text: &str) -> Result<()> {
    static SECRET: LazyLock<regex::Regex> = LazyLock::new(|| {
        regex::Regex::new(
            r"-----BEGIN (?:RSA |OPENSSH |EC )?PRIVATE KEY-----|\bsk-[A-Za-z0-9_-]{20,}",
        )
        .expect("valid attachment credential pattern")
    });
    if text.contains('\0') || SECRET.is_match(text) {
        return Err("拒绝二进制、私钥或疑似API密钥附件".into());
    }
    Ok(())
}

fn normalize_image(raw: &[u8]) -> Result<(Vec<u8>, u32, u32)> {
    let reader = ImageReader::new(Cursor::new(raw)).with_guessed_format()?;
    if !matches!(
        reader.format(),
        Some(ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::WebP | ImageFormat::Bmp)
    ) {
        return Err("unsupported image".into());
    }
    let mut decoder = reader.into_decoder()?;
    let (width, height) = decoder.dimensions();
    if u64::from(width) * u64::from(height) > 16_000_000 || width == 0 || height == 0 {
        return Err("image dimensions exceed limit".into());
    }
    let orientation = decoder.orientation()?;
    let mut image = DynamicImage::from_decoder(decoder)?;
    image.apply_orientation(orientation);
    if image.width() > 1280 || image.height() > 1280 {
        image = image.resize(1280, 1280, image::imageops::FilterType::CatmullRom);
    }
    let image = image.into_rgb8();
    let (width, height) = image.dimensions();
    let mut jpeg = Vec::new();
    JpegEncoder::new_with_quality(&mut jpeg, 75).encode_image(&image)?;
    if jpeg.len() > 512 * 1024 {
        return Err("normalized image exceeds limit".into());
    }
    Ok((jpeg, width, height))
}

fn identity(value: &Value) -> Result<&str> {
    let id = value.as_str().ok_or("invalid identity")?;
    if id.is_empty()
        || id.len() > 128
        || !id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
    {
        return Err("invalid identity".into());
    }
    Ok(id)
}

impl AttachmentStore {
    pub fn open(directory: Option<&Path>) -> Result<Self> {
        let db = match directory {
            Some(path) => {
                std::fs::create_dir_all(path)?;
                Connection::open(path.join("attachments.sqlite3"))?
            }
            None => Connection::open_in_memory()?,
        };
        db.execute_batch("CREATE TABLE IF NOT EXISTS attachments(id TEXT PRIMARY KEY, conversation TEXT NOT NULL, name TEXT NOT NULL, media TEXT NOT NULL, data BLOB NOT NULL, sha256 TEXT NOT NULL)")?;
        for (column, sql_type) in [
            ("width", "INTEGER"),
            ("height", "INTEGER"),
            ("extracted_text", "TEXT"),
            ("extracted_sha256", "TEXT"),
            ("extraction_note", "TEXT"),
        ] {
            let exists: bool = db.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('attachments') WHERE name=?)",
                [column],
                |row| row.get(0),
            )?;
            if !exists {
                db.execute_batch(&format!(
                    "ALTER TABLE attachments ADD COLUMN {column} {sql_type}"
                ))?;
            }
        }
        Ok(Self { db })
    }

    pub fn count(&self) -> Result<usize> {
        Ok(self
            .db
            .query_row("SELECT count(*) FROM attachments", [], |row| row.get(0))?)
    }

    pub fn upload(&self, value: &Value) -> Result<Value> {
        let conversation = identity(&value["conversation_id"])?;
        let name = value["name"].as_str().ok_or("附件名称或大小无效")?;
        let encoded = value["data"].as_str().ok_or("附件名称或大小无效")?;
        if name.is_empty()
            || name.chars().count() > 120
            || name.starts_with('.')
            || name.chars().any(|c| c == '/' || c == '\\' || c < ' ')
            || encoded.len() > 12 * 1024 * 1024
        {
            return Err("附件名称或大小无效".into());
        }
        let mut raw = STANDARD.decode(encoded).map_err(|_| "附件编码无效")?;
        if raw.is_empty() || raw.len() > 8 * 1024 * 1024 {
            return Err("附件需为1字节至8MiB".into());
        }
        let suffix = Path::new(name)
            .extension()
            .and_then(|x| x.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        let (mut width, mut height, mut extraction) = (None, None, None);
        let media = match suffix.as_str() {
            "txt" | "md" | "py" | "json" | "csv" | "log" => {
                if raw.len() > 1024 * 1024 {
                    return Err("文本附件超过1MiB".into());
                }
                check_text(std::str::from_utf8(&raw).map_err(|_| "文本附件需为UTF-8")?)?;
                "text/plain"
            }
            "pdf" | "docx" => {
                let doc = crate::document_parser::extract(&raw, &suffix)?;
                check_text(&doc.text)?;
                extraction = Some(doc);
                if suffix == "pdf" {
                    "application/pdf"
                } else {
                    "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
                }
            }
            "png" | "jpg" | "jpeg" | "webp" | "bmp" => {
                let (image, w, h) =
                    normalize_image(&raw).map_err(|_| "Invalid or oversized image")?;
                raw = image;
                (width, height) = (Some(w), Some(h));
                "image/jpeg"
            }
            _ => return Err("支持PNG/JPEG/WebP/BMP、PDF、DOCX及UTF-8文本".into()),
        };
        let mut bytes = [0u8; 16];
        getrandom::fill(&mut bytes)?;
        let id: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        let extracted = extraction.as_ref().map(|doc| doc.text.as_str());
        self.db.execute(
            "INSERT INTO attachments(id,conversation,name,media,data,sha256,width,height,extracted_text,extracted_sha256,extraction_note) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
            params![id, conversation, name, media, raw, digest(&raw), width, height, extracted,
                extracted.map(|text| digest(text.as_bytes())), extraction.as_ref().map(|doc| &doc.note)],
        )?;
        let mut result = json!({"id":id,"name":name,"media":media,"size":raw.len(),"width":width,"height":height});
        if let Some(doc) = extraction {
            result["text_chars"] = json!(doc.text.chars().count());
            result["note"] = json!(doc.note);
        }
        Ok(result)
    }

    pub fn context(&self, ids: &Value, conversation: &Value) -> Result<AttachmentContext> {
        let conversation = identity(conversation)?;
        let ids = ids.as_array().ok_or("每次最多4个不同附件")?;
        let mut unique = HashSet::new();
        if ids.len() > 4
            || ids
                .iter()
                .any(|id| id.as_str().is_none_or(|id| !unique.insert(id)))
        {
            return Err("每次最多4个不同附件".into());
        }
        let mut attachments = Vec::new();
        let mut images = Vec::new();
        let mut hashes = Vec::new();
        for id in ids {
            let id = identity(id)?;
            let row = self
                .db
                .query_row(
                    "SELECT name,media,data,sha256,width,height,extracted_text,extracted_sha256 FROM attachments WHERE id=? AND conversation=?",
                    params![id, conversation],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, Vec<u8>>(2)?, r.get::<_, String>(3)?,
                        r.get::<_, Option<u32>>(4)?, r.get::<_, Option<u32>>(5)?, r.get::<_, Option<String>>(6)?, r.get::<_, Option<String>>(7)?)),
                )
                .optional()?;
            let (name, media, raw, hash, width, height, extracted, extracted_hash) =
                row.ok_or("attachment not found")?;
            if raw.len() > 8 * 1024 * 1024 || digest(&raw) != hash {
                return Err("附件完整性校验失败".into());
            }
            let mut entry = json!({"id":id,"name":name,"media":media,"size":raw.len(),"width":width,"height":height});
            if media.starts_with("image/") {
                images.push(json!({"type":"image_url","image_url":{"url":format!("data:{media};base64,{}", STANDARD.encode(&raw))}}));
            } else {
                let text = if let Some(text) = extracted.as_deref() {
                    if Some(digest(text.as_bytes())) != extracted_hash {
                        return Err("文档文字完整性校验失败".into());
                    }
                    text
                } else if media == "text/plain" {
                    std::str::from_utf8(&raw)?
                } else {
                    return Err("文档文字完整性校验失败".into());
                };
                entry["text_excerpt"] = json!(text.chars().take(4000).collect::<String>());
                entry["excerpt_partial"] = json!(text.chars().count() > 4000);
            }
            attachments.push(entry);
            hashes.push((hash, extracted_hash));
        }
        Ok(AttachmentContext {
            references: json!({"attachments":attachments}),
            images,
            hashes,
        })
    }
}
