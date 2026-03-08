//! Web 模块 - Web 控制台相关

/// Web 静态资源
#[allow(dead_code)]
pub const STATIC_ASSETS: &str = include_str!("../web_assets_placeholder.txt");

/// 获取 Web 控制台 HTML
#[allow(dead_code)]
pub fn get_index_html() -> &'static str {
    // TODO: 提供实际的 Web 控制台
    "<html><body><h1>incrementalBackup Web Console</h1><p>Coming soon...</p></body></html>"
}
