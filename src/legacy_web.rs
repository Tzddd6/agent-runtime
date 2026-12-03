use axum::{
    extract::Path,
    http::{StatusCode, header::CONTENT_TYPE},
    response::{Html, IntoResponse, Response},
};

macro_rules! static_assets {
    ($($path:literal),+ $(,)?) => {
        fn bytes(path: &str) -> Option<&'static [u8]> {
            match path {
                $($path => Some(include_bytes!(concat!("../assets/legacy-web/", $path))),)+
                _ => None,
            }
        }
    };
}

static_assets! {
    "chat.js",
    "console.js",
    "guizang.css",
    "markdown.js",
    "native-chat.js",
    "theme.js",
    "vendor/katex/fonts/KaTeX_AMS-Regular.ttf",
    "vendor/katex/fonts/KaTeX_AMS-Regular.woff",
    "vendor/katex/fonts/KaTeX_AMS-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Caligraphic-Bold.ttf",
    "vendor/katex/fonts/KaTeX_Caligraphic-Bold.woff",
    "vendor/katex/fonts/KaTeX_Caligraphic-Bold.woff2",
    "vendor/katex/fonts/KaTeX_Caligraphic-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Caligraphic-Regular.woff",
    "vendor/katex/fonts/KaTeX_Caligraphic-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Fraktur-Bold.ttf",
    "vendor/katex/fonts/KaTeX_Fraktur-Bold.woff",
    "vendor/katex/fonts/KaTeX_Fraktur-Bold.woff2",
    "vendor/katex/fonts/KaTeX_Fraktur-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Fraktur-Regular.woff",
    "vendor/katex/fonts/KaTeX_Fraktur-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Main-Bold.ttf",
    "vendor/katex/fonts/KaTeX_Main-Bold.woff",
    "vendor/katex/fonts/KaTeX_Main-Bold.woff2",
    "vendor/katex/fonts/KaTeX_Main-BoldItalic.ttf",
    "vendor/katex/fonts/KaTeX_Main-BoldItalic.woff",
    "vendor/katex/fonts/KaTeX_Main-BoldItalic.woff2",
    "vendor/katex/fonts/KaTeX_Main-Italic.ttf",
    "vendor/katex/fonts/KaTeX_Main-Italic.woff",
    "vendor/katex/fonts/KaTeX_Main-Italic.woff2",
    "vendor/katex/fonts/KaTeX_Main-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Main-Regular.woff",
    "vendor/katex/fonts/KaTeX_Main-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Math-BoldItalic.ttf",
    "vendor/katex/fonts/KaTeX_Math-BoldItalic.woff",
    "vendor/katex/fonts/KaTeX_Math-BoldItalic.woff2",
    "vendor/katex/fonts/KaTeX_Math-Italic.ttf",
    "vendor/katex/fonts/KaTeX_Math-Italic.woff",
    "vendor/katex/fonts/KaTeX_Math-Italic.woff2",
    "vendor/katex/fonts/KaTeX_SansSerif-Bold.ttf",
    "vendor/katex/fonts/KaTeX_SansSerif-Bold.woff",
    "vendor/katex/fonts/KaTeX_SansSerif-Bold.woff2",
    "vendor/katex/fonts/KaTeX_SansSerif-Italic.ttf",
    "vendor/katex/fonts/KaTeX_SansSerif-Italic.woff",
    "vendor/katex/fonts/KaTeX_SansSerif-Italic.woff2",
    "vendor/katex/fonts/KaTeX_SansSerif-Regular.ttf",
    "vendor/katex/fonts/KaTeX_SansSerif-Regular.woff",
    "vendor/katex/fonts/KaTeX_SansSerif-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Script-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Script-Regular.woff",
    "vendor/katex/fonts/KaTeX_Script-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Size1-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Size1-Regular.woff",
    "vendor/katex/fonts/KaTeX_Size1-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Size2-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Size2-Regular.woff",
    "vendor/katex/fonts/KaTeX_Size2-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Size3-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Size3-Regular.woff",
    "vendor/katex/fonts/KaTeX_Size3-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Size4-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Size4-Regular.woff",
    "vendor/katex/fonts/KaTeX_Size4-Regular.woff2",
    "vendor/katex/fonts/KaTeX_Typewriter-Regular.ttf",
    "vendor/katex/fonts/KaTeX_Typewriter-Regular.woff",
    "vendor/katex/fonts/KaTeX_Typewriter-Regular.woff2",
    "vendor/katex/katex.min.css",
    "vendor/katex/katex.min.js",
    "workspace.css",
}

pub async fn chat() -> Html<&'static str> {
    Html(include_str!("../assets/legacy-web/chat.html"))
}

pub async fn console() -> Html<&'static str> {
    Html(include_str!("../assets/legacy-web/console.html"))
}

pub async fn asset(Path(path): Path<String>) -> Response {
    let Some(bytes) = bytes(&path) else {
        return (
            StatusCode::NOT_FOUND,
            axum::Json(serde_json::json!({"error":"资源不存在"})),
        )
            .into_response();
    };
    let media = match path.rsplit_once('.').map(|(_, extension)| extension) {
        Some("css") => "text/css",
        Some("js") => "application/javascript",
        Some("woff") => "font/woff",
        Some("woff2") => "font/woff2",
        Some("ttf") => "font/ttf",
        _ => "application/octet-stream",
    };
    ([(CONTENT_TYPE, media)], bytes).into_response()
}
