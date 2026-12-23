/* Swagger UI 中文界面增强：只翻译常见界面文案，不修改接口响应内容。 */
(function () {
    "use strict";

    var translations = {
        "Schemas": "数据模型",
        "Models": "数据模型",
        "Model": "数据模型",
        "Select a definition": "请选择数据模型",
        "Request": "请求",
        "Request URL": "请求地址",
        "Request headers": "请求头",
        "Request body": "请求体",
        "Responses": "响应",
        "Response Schema": "响应结构",
        "Response Headers": "响应头",
        "Example Value": "示例值",
        "Schema": "数据结构",
        "Parameters": "请求参数",
        "Query parameters": "查询参数",
        "Path parameters": "路径参数",
        "Header parameters": "请求头参数",
        "Body": "请求体",
        "Required": "必填",
        "Optional": "可选",
        "Try it out": "试一下",
        "Execute": "执行请求",
        "Clear": "清空",
        "Curl": "命令行示例",
        "URL": "地址",
        "Server": "服务器",
        "Servers": "服务器",
        "Authorize": "授权",
        "Download": "下载",
        "Copy": "复制",
        "Copied": "已复制",
        "Close": "关闭",
        "Cancel": "取消",
        "Apply": "应用",
        "Default": "默认",
        "Value": "值",
        "Description": "说明",
        "Content Type": "内容类型",
        "Additional properties": "附加属性",
        "Items": "数组元素",
        "Enum": "枚举值",
        "Format": "格式",
        "Type": "类型",
        "string": "字符串",
        "number": "数值",
        "integer": "整数",
        "boolean": "布尔值",
        "object": "对象",
        "array": "数组",
        "array of string": "字符串数组",
        "array of objects": "对象数组",
        "No value": "无",
        "Example": "示例",
        "string<email>": "邮箱字符串",
        "string<uuid>": "UUID 字符串",
        "string<date-time>": "日期时间字符串",
        "string<date>": "日期字符串",
        "string<binary>": "二进制文件",
        "https://example.com": "https://example.com"
    };

    var uiSelector = ".topbar, .information-container, .opblock-tag, .opblock-summary, " +
        ".opblock-description-wrapper, .opblock-section-header, .tab, .btn, .model-box, " +
        ".model-title, .prop-type, .prop-format, .response-col_description, .response-col_links, " +
        ".dialog-ux, .auth-wrapper, .fallback, h1, h2, h3, h4";

    function translateTree(root) {
        if (!root || !(root instanceof Element)) return;
        if (root.matches(uiSelector)) translateElement(root);
        root.querySelectorAll(uiSelector).forEach(translateElement);
    }

    function translateElement(element) {
        if (element.closest("pre, code, textarea, input, .response-col_status, .model, .json-schema-2020-12")) return;
        var walker = document.createTreeWalker(element, NodeFilter.SHOW_TEXT, {
            acceptNode: function (node) {
                if (!node.nodeValue.trim()) return NodeFilter.FILTER_REJECT;
                var parent = node.parentElement;
                if (parent && parent.closest("pre, code, textarea, input, .response-col_status, .model, .json-schema-2020-12")) {
                    return NodeFilter.FILTER_REJECT;
                }
                return NodeFilter.FILTER_ACCEPT;
            }
        });
        var nodes = [];
        while (walker.nextNode()) nodes.push(walker.currentNode);
        nodes.forEach(function (node) {
            var original = node.nodeValue;
            var key = original.trim();
            if (Object.prototype.hasOwnProperty.call(translations, key)) {
                node.nodeValue = original.replace(key, translations[key]);
            }
        });
    }

    function addChineseGuide() {
        var container = document.querySelector(".information-container");
        if (!container || container.querySelector(".chinese-guide")) return;
        var guide = document.createElement("div");
        guide.className = "chinese-guide";
        guide.style.cssText = "margin:16px 0 24px;padding:16px 20px;border:1px solid #89b4fa;border-radius:8px;background:#f0f6ff;color:#17365d;line-height:1.7";
        guide.innerHTML = "<strong>多 Agent 智能运维系统 · 中文接口指南</strong><br>" +
            "推荐体验顺序：<b>触发故障处理流程</b> → <b>查询 Agent 工作流状态</b> → <b>查询服务拓扑</b> → <b>检测指标异常</b>。<br>" +
            "“触发故障处理流程”可直接点击 <b>试一下 → 执行请求</b>，无需填写请求体，即可运行默认演示。";
        container.appendChild(guide);
    }

    function refresh() {
        translateTree(document.body);
        addChineseGuide();
    }

    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", refresh);
    } else {
        refresh();
    }
    new MutationObserver(function (mutations) {
        mutations.forEach(function (mutation) {
            mutation.addedNodes.forEach(function (node) {
                if (node instanceof Element) translateTree(node);
            });
        });
        addChineseGuide();
    }).observe(document.documentElement, { childList: true, subtree: true });
})();
