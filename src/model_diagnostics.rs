use serde_json::{Value, json};
use std::error::Error;
use std::io::{ErrorKind, Read};

pub fn message(code: &str) -> &'static str {
    match code {
        "unconfigured" => "请先保存并选用模型配置。",
        "network" => "无法连接模型服务，请核对服务地址和网络。",
        "dns" => "无法解析模型服务地址，请检查 DNS。",
        "tls" => "模型服务的 TLS 握手失败，请检查服务端网络或代理。",
        "refused" => "服务或代理拒绝连接，请核对端口是否在监听。",
        "proxy_auth" => "代理要求认证，请核对代理配置。",
        "request_timeout" => "本次模型请求已超时，未自动重试。",
        "service_unavailable" => "本地模型服务不可用，请核对服务状态。",
        "timeout" => "连接模型服务超时，请检查网络和代理。",
        "auth" => "模型服务拒绝认证，请核对当前配置的密钥。",
        "forbidden" => "模型服务拒绝访问，请检查账户和模型权限。",
        "balance" => "模型服务报告余额不足。",
        "rate_limit" => "模型服务限流，请稍后再试。",
        "model" => "模型标识不可用，请核对当前配置的模型名和访问权限。",
        "request" => "模型服务拒绝了请求参数，请核对模型名和接口设置。",
        "stream" => "模型响应未完整结束，请检查供应商连接和输出预算。",
        "catalog" => "已连接服务，但无法通过模型列表确认当前模型。",
        "available" => "模型列表已返回，当前配置的模型可见。",
        _ => "模型服务返回异常，请检查供应商状态。",
    }
}

pub fn failure(status: u16, code: &str) -> Value {
    let mut response = crate::kernel::error(status, message(code));
    response["error_code"] = json!(code);
    response["tool_calls"] = Value::Null;
    response["usage"] = json!({});
    response
}

pub fn http_status(status: u16) -> &'static str {
    match status {
        400 | 404 | 422 => "request",
        401 => "auth",
        402 => "balance",
        403 => "forbidden",
        407 => "proxy_auth",
        429 => "rate_limit",
        _ => "upstream",
    }
}

pub fn completion(response: reqwest::blocking::Response) -> Value {
    let status = response.status().as_u16();
    let mut code = http_status(status);
    if matches!(status, 400 | 404 | 422) {
        let mut body = Vec::new();
        if response.take(16_385).read_to_end(&mut body).is_ok()
            && body.len() <= 16_384
            && let Ok(body) = serde_json::from_slice::<Value>(&body)
        {
            let detail = &body["error"];
            if matches!(
                detail["code"].as_str(),
                Some("model_not_found" | "invalid_model")
            ) || matches!(
                detail["message"].as_str(),
                Some("Model Not Exist" | "Model Not Exist.")
            ) {
                code = "model";
            }
        }
    }
    failure(if status >= 400 { status } else { 502 }, code)
}

pub fn transport(error: &reqwest::Error) -> &'static str {
    if error.is_timeout() {
        return "timeout";
    }
    let mut cause = error.source();
    while let Some(error) = cause {
        if let Some(error) = error.downcast_ref::<std::io::Error>() {
            match error.kind() {
                ErrorKind::ConnectionRefused => return "refused",
                ErrorKind::TimedOut => return "timeout",
                _ => (),
            }
        }
        // The resolver and TLS stack are nested behind reqwest's connector.
        // Inspect their categories locally and keep the original error out of the response.
        let reason = error.to_string().to_ascii_lowercase();
        if [
            "dns error",
            "failed to lookup address",
            "name or service not known",
            "temporary failure in name resolution",
        ]
        .iter()
        .any(|text| reason.contains(text))
        {
            return "dns";
        }
        if [
            "tls",
            "invalid peer certificate",
            "certificate verify",
            "unknownissuer",
        ]
        .iter()
        .any(|text| reason.contains(text))
        {
            return "tls";
        }
        if reason.contains("proxy authentication required")
            || reason.contains("proxy authorization required")
        {
            return "proxy_auth";
        }
        cause = error.source();
    }
    "network"
}
