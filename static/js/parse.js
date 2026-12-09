// MDUI inserts snackbar messages as HTML, so encode text before passing it in.
function showTextSnackbar(message, timeout = 4000) {
    const text = document.createElement("div");
    text.textContent = message;
    mdui.snackbar({ message: text.innerHTML, timeout });
}

function safeMediaURL(value) {
    if (typeof value !== "string") {
        return null;
    }
    try {
        const url = new URL(value);
        if ((url.protocol === "http:" || url.protocol === "https:") && !url.username && !url.password) {
            return url.href;
        }
    } catch {
        // The API may return empty or malformed URLs for optional media.
    }
    return null;
}

function appendDownloadLink(container, url, label, filename) {
    if (!url) {
        return;
    }
    const link = document.createElement("a");
    link.className = "mdui-btn mdui-btn-raised";
    link.href = url;
    link.target = "_blank";
    link.rel = "noopener";
    link.download = filename;
    link.referrerPolicy = "no-referrer";
    const text = document.createElement("span");
    text.textContent = label;
    link.append(text);
    container.append(link);
    return link;
}

function renderParseResult(data) {
    const result = document.createDocumentFragment();
    const title = document.createElement("h4");
    title.textContent = typeof data.title === "string" ? data.title : "";
    result.append(title);
    appendDownloadLink(result, safeMediaURL(data.cover_url), "下载封面", "video");
    appendDownloadLink(result, safeMediaURL(data.video_url), "下载视频", "video");
    appendDownloadLink(result, safeMediaURL(data.music_url), "下载音频", "audio");

    const gallery = Array.isArray(data.images) ? data.images.flatMap((item, index) => {
        const url = safeMediaURL(item?.url);
        const livePhotoURL = safeMediaURL(item?.live_photo_url);
        return url || livePhotoURL ? [{ url, livePhotoURL, number: index + 1 }] : [];
    }) : [];
    if (gallery.length > 0) {
        const header = document.createElement("div");
        header.style.cssText = "display: flex; justify-content: space-between; align-items: center; margin-bottom: 1em;";
        const label = document.createElement("h4");
        label.style.margin = "0";
        label.textContent = "图集";
        header.append(label);

        const images = gallery.filter(item => item.url);
        if (images.length > 0) {
            const download = document.createElement("button");
            download.type = "button";
            download.className = "mdui-btn mdui-color-theme-accent mdui-ripple";
            const downloadLabel = document.createElement("span");
            downloadLabel.textContent = "下载全部图片";
            download.append(downloadLabel);
            download.addEventListener("click", () => downloadAllImages(images, title.textContent));
            header.append(download);
        }
        result.append(document.createElement("hr"), header);

        for (const item of gallery) {
            const card = document.createElement("div");
            card.style.cssText = "display: inline-block; margin: 1em; text-align: center;";
            const links = document.createElement("div");
            links.style.marginTop = "0.5em";
            if (item.url) {
                const image = document.createElement("img");
                image.src = item.url;
                image.referrerPolicy = "no-referrer";
                image.style.cssText = "width: 160px; display: block; margin-bottom: 0.5em;";
                card.append(image);
                const imageLink = appendDownloadLink(links, item.url, "下载图片", "image_" + item.number + "." + getImageExtension(item.url));
                imageLink.style.cssText = "text-transform: none; margin-right: 0.5em;";
            }
            if (item.livePhotoURL) {
                const livePhotoLink = appendDownloadLink(links, item.livePhotoURL, "下载LivePhoto", "live_photo_" + item.number + ".mp4");
                livePhotoLink.style.textTransform = "none";
            }
            card.append(links);
            result.append(card);
        }
    }

    document.querySelector(".down").replaceChildren(result);
}

async function setValue() {
    const data = document.getElementById("url").value.trim();
    if (!data) {
        showTextSnackbar("需要解析的视频地址不能为空");
        return;
    }

    let response;
    let httpStatus = 0;
    let retryAfter = null;
    try {
        const request = await fetch("/video/share/url/parse?url=" + encodeURIComponent(data));
        httpStatus = request.status;
        retryAfter = request.headers.get("Retry-After");
        response = await request.json();
    } catch {
        showTextSnackbar("解析请求失败，请稍后重试");
        return;
    }

    if (response?.code === 200 && response.data) {
        renderParseResult(response.data);
        showTextSnackbar("解析成功");
        return;
    }

    // 新的准入/停机中间件可能返回 v1 错误信封（HTTP 429/503），
    // 旧路由业务失败仍为 HTTP 200 + code:201。
    const apiMessage = typeof response?.error?.message === "string" ? response.error.message : "";
    const legacyDetail = typeof response?.msg === "string" ? response.msg : "";
    const detail = apiMessage || legacyDetail;
    if (httpStatus === 429 || response?.error?.code === "RATE_LIMITED") {
        const wait = retryAfter ? `（建议 ${retryAfter} 秒后重试）` : "";
        showTextSnackbar("请求过于频繁，同一 IP 并发解析已达上限" + wait + (detail ? "：" + detail : ""), 6000);
    } else if (httpStatus === 503 || response?.error?.code === "SERVICE_SHUTTING_DOWN") {
        showTextSnackbar("服务正在停机维护，解析请求已被排空取消，请稍后重试" + (detail ? "：" + detail : ""), 6000);
    } else {
        showTextSnackbar("解析失败，视频不存在或者链接不正确" + (detail ? "：" + detail : ""));
    }
}

function clearInput() {
    document.getElementById("url").value = "";
}
