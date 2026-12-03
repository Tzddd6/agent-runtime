use std::{
    collections::HashSet,
    io::{Cursor, Read, Seek, Write},
    path::PathBuf,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const MAX_CHARS: usize = 120_000;
const WORD: &str = "http://schemas.openxmlformats.org/wordprocessingml/2006/main";

pub struct Extracted {
    pub text: String,
    pub note: String,
}

pub fn extract(raw: &[u8], suffix: &str) -> Result<Extracted, &'static str> {
    let (text, truncated, note) = match suffix {
        "docx" => {
            let (text, truncated) = docx(raw)?;
            (
                text,
                truncated,
                "提取 Word 正文、表格文字及页眉页脚；不执行宏，不读取外部链接。",
            )
        }
        "pdf" => (pdf(raw)?, false, "提取 PDF 前 60 页的文字层。"),
        _ => return Err("文档类型不受支持"),
    };
    let cleaned = text.replace('\0', "");
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        return Err("没有提取到文字");
    }
    let suffix = if truncated || cleaned.chars().count() > MAX_CHARS {
        " 正文已截断至 120000 字符。"
    } else {
        ""
    };
    Ok(Extracted {
        text: cleaned.chars().take(MAX_CHARS).collect(),
        note: format!("{note}{suffix}"),
    })
}

fn pdf(raw: &[u8]) -> Result<String, &'static str> {
    const INVALID: &str = "PDF 损坏、已加密或无法解析";
    if !raw.starts_with(b"%PDF-") {
        return Err("PDF 文件头无效");
    }
    let doc = lopdf::Document::load_mem(raw).map_err(|_| INVALID)?;
    if doc.was_encrypted() || doc.is_encrypted() {
        return Err(INVALID);
    }
    if let Some(text) = pdf_layout(raw) {
        return Ok(text);
    }
    let mut text = String::new();
    for page in doc.get_pages().into_keys().take(60) {
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(
            &doc.extract_text_with_limit(&[page], 8 * 1024 * 1024)
                .map_err(|_| INVALID)?,
        );
        if text.chars().count() > MAX_CHARS + 1 {
            break;
        }
    }
    Ok(text)
}

fn pdf_layout(raw: &[u8]) -> Option<String> {
    let executable = std::env::var_os("AIOS_PDFTOTEXT_BIN")
        .map_or_else(|| PathBuf::from("/usr/bin/pdftotext"), PathBuf::from);
    if !executable.is_absolute() || !executable.is_file() {
        return None;
    }
    let mut input = tempfile::NamedTempFile::new().ok()?;
    input.write_all(raw).ok()?;
    let mut output = tempfile::tempfile().ok()?;
    let mut command = Command::new(executable);
    command
        .env_clear()
        .env("LANG", "C.UTF-8")
        .args(["-f", "1", "-l", "60", "-enc", "UTF-8", "-layout"])
        .arg(input.path())
        .arg("-")
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::from(output.try_clone().ok()?));
    for name in ["FONTCONFIG_FILE", "FONTCONFIG_PATH", "LD_LIBRARY_PATH"] {
        if let Some(value) = std::env::var_os(name) {
            command.env(name, value);
        }
    }
    const OUTPUT_LIMIT: u64 = 8 * 1024 * 1024;
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Limit the converter's output before it is collected from the scratch file.
        unsafe {
            command.pre_exec(|| {
                let limit = libc::rlimit {
                    rlim_cur: OUTPUT_LIMIT,
                    rlim_max: OUTPUT_LIMIT,
                };
                if libc::setrlimit(libc::RLIMIT_FSIZE, &limit) == 0 {
                    Ok(())
                } else {
                    Err(std::io::Error::last_os_error())
                }
            });
        }
    }
    rust_runtime::process_lifetime::terminate_with_parent(&mut command);
    let mut child = command.spawn().ok()?;
    let start = Instant::now();
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(None) if start.elapsed() < Duration::from_secs(10) => {
                std::thread::sleep(Duration::from_millis(5))
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    output.rewind().ok()?;
    let mut bytes = Vec::new();
    output.take(OUTPUT_LIMIT + 1).read_to_end(&mut bytes).ok()?;
    if bytes.len() as u64 > OUTPUT_LIMIT {
        return None;
    }
    Some(String::from_utf8_lossy(&bytes).into_owned())
}

fn docx(raw: &[u8]) -> Result<(String, bool), &'static str> {
    const INVALID: &str = "不是有效的 DOCX 文档";
    const BAD_ZIP: &str = "Word 压缩包异常、加密或包含宏";
    const MAX_XML: u64 = 4 * 1024 * 1024;
    let mut zip = zip::ZipArchive::new(Cursor::new(raw)).map_err(|_| INVALID)?;
    // ZipArchive indexes by name and can collapse duplicate central directory entries.
    if zip.len() > 512 || central_entry_count(raw, zip.central_directory_start()) != Some(zip.len())
    {
        return Err(BAD_ZIP);
    }
    let mut seen = HashSet::new();
    let mut extras = Vec::new();
    let mut size = 0u64;
    for index in 0..zip.len() {
        let entry = zip.by_index_raw(index).map_err(|_| BAD_ZIP)?;
        let name = entry.name().to_owned();
        size = size.saturating_add(entry.size());
        if size > 32 * 1024 * 1024
            || entry.encrypted()
            || entry.enclosed_name().is_none()
            || name.split('/').any(|part| part == "..")
            || name.to_ascii_lowercase().ends_with("vbaproject.bin")
            || !seen.insert(name.clone())
        {
            return Err(BAD_ZIP);
        }
        if (name.starts_with("word/header") || name.starts_with("word/footer"))
            && name.ends_with(".xml")
        {
            extras.push(name);
        }
    }
    if !seen.contains("[Content_Types].xml") {
        return Err(INVALID);
    }
    extras.sort();
    let mut paragraphs = Vec::new();
    let mut characters = 0;
    for name in std::iter::once("word/document.xml").chain(extras.iter().map(String::as_str)) {
        let entry = zip.by_name(name).map_err(|_| INVALID)?;
        if entry.size() > MAX_XML {
            return Err("Word 正文超过解析上限");
        }
        let mut xml = Vec::new();
        entry
            .take(MAX_XML + 1)
            .read_to_end(&mut xml)
            .map_err(|_| INVALID)?;
        if xml.len() as u64 > MAX_XML {
            return Err("Word 正文超过解析上限");
        }
        let xml = xml_string(&xml).ok_or(INVALID)?;
        let upper = xml.to_ascii_uppercase();
        if upper.contains("<!DOCTYPE") || upper.contains("<!ENTITY") {
            return Err("Word 不允许 XML 外部实体");
        }
        let doc = roxmltree::Document::parse(&xml).map_err(|_| INVALID)?;
        for paragraph in doc.descendants().filter(|n| n.has_tag_name((WORD, "p"))) {
            let mut text = String::new();
            for node in paragraph
                .descendants()
                .filter(|n| n.tag_name().namespace() == Some(WORD))
            {
                match node.tag_name().name() {
                    "t" => text.push_str(node.text().unwrap_or("")),
                    "tab" => text.push('\t'),
                    "br" => text.push('\n'),
                    _ => {}
                }
            }
            characters += text.chars().count() + 1;
            paragraphs.push(text);
            if characters > MAX_CHARS {
                return Ok((paragraphs.join("\n"), true));
            }
        }
    }
    Ok((paragraphs.join("\n"), false))
}

fn central_entry_count(raw: &[u8], start: u64) -> Option<usize> {
    let mut offset = usize::try_from(start).ok()?;
    let mut count = 0;
    loop {
        match raw.get(offset..)?.get(..4)? {
            b"PK\x01\x02" => {
                let header = raw.get(offset..)?.get(..46)?;
                let additional: usize = [28, 30, 32]
                    .into_iter()
                    .map(|i| usize::from(u16::from_le_bytes([header[i], header[i + 1]])))
                    .sum();
                offset = offset.checked_add(46 + additional)?;
                count += 1;
                if count > 512 {
                    return None;
                }
            }
            b"PK\x05\x06" | b"PK\x06\x06" => return Some(count),
            _ => return None,
        }
    }
}

fn xml_string(raw: &[u8]) -> Option<String> {
    if raw.starts_with(&[0xff, 0xfe]) || raw.starts_with(&[0xfe, 0xff]) {
        let little = raw[0] == 0xff;
        let bytes = raw.get(2..)?;
        if bytes.len() % 2 != 0 {
            return None;
        }
        let words: Vec<_> = bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| {
                if little {
                    u16::from_le_bytes([c[0], c[1]])
                } else {
                    u16::from_be_bytes([c[0], c[1]])
                }
            })
            .collect();
        String::from_utf16(&words).ok()
    } else {
        std::str::from_utf8(raw)
            .ok()
            .map(|s| s.trim_start_matches('\u{feff}').to_owned())
    }
}
