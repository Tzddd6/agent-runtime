//! Owner-scoped attachment files, normalized images, and integrity-checked reads.
use crate::database::{now, Result, RuntimeDatabase};
use crate::document_parser::{document_result, docx_text, MAX_UPLOAD};
use crate::knowledge::contains_secret;
use image::codecs::jpeg::JpegEncoder;
use image::{DynamicImage, ImageDecoder, ImageFormat, ImageReader, Limits};
use rusqlite::Connection;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Cursor, Read, Write};
use std::path::Path;

fn sha(data: &[u8]) -> String {
    format!("{:x}", Sha256::digest(data))
}
fn check_text(text: &str) -> Result<()> {
    if text.contains('\0') || contains_secret(text) {
        return Err("拒绝二进制、私钥或疑似API密钥附件".into());
    }
    Ok(())
}
fn valid_id(value: &str) -> bool {
    (4..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

const PENDING: &str = ".aios-upload-";
const MARKER: &[u8] = b"AIOS attachment v1\n";

fn private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn unlink_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn reconcile(db: &Connection, root: &Path, id: &str) -> Result<()> {
    let marker = root.join(format!("{PENDING}{id}"));
    let metadata = match fs::symlink_metadata(&marker) {
        Ok(metadata) => metadata,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
    };
    if !metadata.is_file() {
        return Ok(());
    }
    let body = root.join(format!("{id}.bin"));
    let valid_marker = if metadata.len() == MARKER.len() as u64 {
        match fs::read(&marker) {
            Ok(contents) => contents == MARKER,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err.into()),
        }
    } else {
        false
    };
    if valid_marker {
        let exists: bool = db
            .prepare_cached("SELECT EXISTS(SELECT 1 FROM attachments WHERE id=?)")?
            .query_row([id], |r| r.get(0))?;
        if !exists {
            unlink_if_present(&body)?;
        }
    } else if body.try_exists()? {
        // A marker with an unfamiliar payload must never authorize removing a file.
        return Ok(());
    }
    unlink_if_present(&marker)?;
    sync_directory(root)?;
    Ok(())
}

fn image(data: &[u8]) -> Result<(Vec<u8>, u32, u32)> {
    let mut reader = ImageReader::new(Cursor::new(data)).with_guessed_format()?;
    if !matches!(
        reader.format(),
        Some(ImageFormat::Png | ImageFormat::Jpeg | ImageFormat::WebP | ImageFormat::Bmp)
    ) {
        return Err("unsupported image format".into());
    }
    let mut limits = Limits::default();
    limits.max_alloc = Some(128 * 1024 * 1024);
    reader.limits(limits);
    let mut decoder = reader.into_decoder()?;
    let (w, h) = decoder.dimensions();
    if w == 0 || h == 0 || u64::from(w) * u64::from(h) > 16_000_000 {
        return Err("image dimensions exceed limit".into());
    }
    let orientation = decoder.orientation()?;
    let mut img = DynamicImage::from_decoder(decoder)?;
    img.apply_orientation(orientation);
    if img.width() > 1280 || img.height() > 1280 {
        img = img.thumbnail(1280, 1280);
    }
    let rgb = img.to_rgb8();
    let mut output = Vec::new();
    JpegEncoder::new_with_quality(&mut output, 75).encode_image(&rgb)?;
    if output.len() > 512 * 1024 {
        return Err("normalized image exceeds limit".into());
    }
    Ok((output, rgb.width(), rgb.height()))
}

impl RuntimeDatabase {
    pub fn recover_uploads(&self, root: &Path) -> Result<()> {
        if root.is_symlink() {
            return Err("附件目录不能是符号链接".into());
        }
        let mut ids = Vec::new();
        for entry in fs::read_dir(root)? {
            let name = entry?.file_name();
            if let Some(id) = name.to_str().and_then(|n| n.strip_prefix(PENDING)) {
                if id.len() == 32
                    && id
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                {
                    ids.push(id.to_owned());
                }
            }
        }
        if !ids.is_empty() {
            self.write(|db| {
                for id in ids {
                    reconcile(db, root, &id)?;
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    pub fn upload(
        &self,
        root: &Path,
        owner: &str,
        name: &str,
        mut data: Vec<u8>,
        pdf: Option<Value>,
    ) -> Result<Value> {
        if !valid_id(owner) {
            return Err("会话和请求 ID 格式无效".into());
        }
        if !(1..=120).contains(&name.chars().count())
            || name.contains(['/', '\\'])
            || name.starts_with('.')
            || name.chars().any(|c| c < ' ')
        {
            return Err("附件名称或大小无效".into());
        }
        if data.is_empty() || data.len() > MAX_UPLOAD {
            return Err("附件需为1字节至8MiB".into());
        }
        let suffix = Path::new(name)
            .extension()
            .and_then(|v| v.to_str())
            .unwrap_or("")
            .to_lowercase();
        let (mut width, mut height) = (None, None);
        let mut extraction = None;
        let media = match suffix.as_str() {
            "txt" | "md" | "py" | "json" | "csv" | "log" => {
                if data.len() > 1024 * 1024 {
                    return Err("文本附件超过1MiB".into());
                }
                check_text(std::str::from_utf8(&data).map_err(|_| "文本附件需为UTF-8")?)?;
                "text/plain"
            }
            "png" | "jpg" | "jpeg" | "webp" | "bmp" => {
                let (bytes, w, h) = image(&data).map_err(|_| "Invalid or oversized image")?;
                data = bytes;
                width = Some(w);
                height = Some(h);
                "image/jpeg"
            }
            "docx" => {
                let (raw, cut) = docx_text(&data)?;
                extraction = Some(document_result(&raw, cut, false)?);
                "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            }
            "pdf" => {
                if !data.starts_with(b"%PDF-") {
                    return Err("PDF 文件头无效".into());
                }
                extraction = Some(pdf.ok_or("PDF 损坏、已加密或无法解析")?);
                "application/pdf"
            }
            _ => return Err("支持PNG/JPEG/WebP/BMP、PDF、DOCX及UTF-8文本".into()),
        };
        let id = uuid::Uuid::new_v4().simple().to_string();
        let mut row = json!({"id":id,"conversation":owner,"name":name,"media":media,"size":data.len(),"sha256":sha(&data),"width":width,"height":height,"created":now()?});
        let mut result = json!({"id":id,"name":name,"media":media,"size":data.len(),"width":width,"height":height});
        if let Some(extracted) = extraction {
            let text = extracted["text"].as_str().ok_or("没有提取到文字")?;
            check_text(text)?;
            row["extracted_text"] = json!(text);
            row["extracted_sha256"] = json!(sha(text.as_bytes()));
            row["extraction_note"] = extracted["note"].clone();
            result["text_chars"] = json!(text.chars().count());
            result["note"] = extracted["note"].clone();
        }
        let path = root.join(format!("{id}.bin"));
        let marker = root.join(format!("{PENDING}{id}"));
        let mut marked = false;
        let publish = self.write(|db| {
            if path.try_exists()? {
                return Err("附件文件已经存在".into());
            }
            let mut intent = private_file(&marker)?;
            marked = true;
            intent.write_all(MARKER)?;
            intent.sync_all()?;
            sync_directory(root)?;
            let mut file = match private_file(&path) {
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    marked = false;
                    drop(intent);
                    unlink_if_present(&marker)?;
                    return Err(err.into());
                }
                result => result?,
            };
            file.write_all(&data)?;
            file.sync_data()?;
            sync_directory(root)?;
            Self::insert_attachment(db, &row)
        });
        if let Err(err) = publish {
            if marked {
                self.write(|db| reconcile(db, root, &id))?;
            }
            return Err(err);
        }
        // The blob and row are now committed. An unremoved marker is safe to
        // reconcile on the next open; never turn this success into a retry.
        if unlink_if_present(&marker).is_ok() {
            let _ = sync_directory(root);
        }
        Ok(result)
    }

    pub fn read_attachment(&self, root: &Path, key: &str, owner: &str) -> Result<(Value, Vec<u8>)> {
        if !valid_id(key) || !valid_id(owner) {
            return Err("会话和请求 ID 格式无效".into());
        }
        let row = self.attachment(key, owner)?;
        let path = root.join(format!("{key}.bin"));
        if path.is_symlink() {
            return Err("附件不能是符号链接".into());
        }
        let mut data = Vec::new();
        File::open(path)?
            .take(MAX_UPLOAD as u64 + 1)
            .read_to_end(&mut data)?;
        if data.len() > MAX_UPLOAD || row["sha256"].as_str() != Some(&sha(&data)) {
            return Err("附件完整性校验失败".into());
        }
        if let Some(text) = row["extracted_text"].as_str() {
            if row["extracted_sha256"].as_str() != Some(&sha(text.as_bytes())) {
                return Err("文档文字完整性校验失败".into());
            }
        }
        Ok((row, data))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restart_reconciles_only_marked_uploads_using_committed_metadata() -> Result<()> {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("files");
        fs::create_dir(&root)?;
        let db = RuntimeDatabase::open(&tmp.path().join("db"))?;
        let saved = db.upload(&root, "owner", "readme.txt", b"hello".to_vec(), None)?;
        let committed = saved["id"].as_str().unwrap();
        let abandoned = uuid::Uuid::new_v4().simple().to_string();
        fs::write(root.join(format!("{PENDING}{committed}")), MARKER)?;
        fs::write(root.join(format!("{PENDING}{abandoned}")), MARKER)?;
        fs::write(root.join(format!("{abandoned}.bin")), b"incomplete")?;
        fs::write(root.join("unmarked.bin"), b"keep")?;
        drop(db);
        let restored = RuntimeDatabase::open(&tmp.path().join("db"))?;
        restored.recover_uploads(&root)?;
        restored.recover_uploads(&root)?;
        assert_eq!(
            restored.read_attachment(&root, committed, "owner")?.1,
            b"hello"
        );
        assert!(!root.join(format!("{abandoned}.bin")).exists());
        assert!(!root.join(format!("{PENDING}{committed}")).exists());
        assert!(!root.join(format!("{PENDING}{abandoned}")).exists());
        assert_eq!(fs::read(root.join("unmarked.bin"))?, b"keep");
        Ok(())
    }
}
