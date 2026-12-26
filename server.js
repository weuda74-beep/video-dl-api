"use strict";

/**
 * 云端免费视频下载后端（适配 Hugging Face Spaces Docker · 端口 7860）
 * - 支持 Facebook / Instagram / TikTok / YouTube / X
 * - 内置 yt-dlp + ffmpeg，异步队列防超时，自动清理临时缓存
 * - 支持可选 ACCESS_TOKEN（口令）与 YTDLP_COOKIES_B64（防 YT/IG 风控）
 */

const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const crypto = require("node:crypto");
const { spawn } = require("node:child_process");

const PORT = Number(process.env.PORT || 7860);
const MAX_CONCURRENT = Math.max(1, Math.min(5, Number(process.env.MAX_CONCURRENT || 2)));
const MAX_SIZE_MB = Math.max(20, Math.min(500, Number(process.env.MAX_SIZE_MB || 200)));
const CACHE_TTL_MS = Math.max(2, Number(process.env.CACHE_TTL_MINUTES || 10)) * 60 * 1000;
const ACCESS_TOKEN = String(process.env.ACCESS_TOKEN || "").trim();
const PROXY_URL = String(process.env.PROXY_URL || process.env.HTTPS_PROXY || "").trim();
const CACHE_DIR = "/tmp/dl_cache";
const COOKIES_FILE = "/tmp/ytdlp_cookies.txt";

fs.mkdirSync(CACHE_DIR, { recursive: true });

// 如果在 Hugging Face Secrets 填了 YTDLP_COOKIES_B64，启动时自动解出 cookies.txt
let HAS_COOKIES = false;
if (process.env.YTDLP_COOKIES_B64) {
  try {
    const decoded = Buffer.from(String(process.env.YTDLP_COOKIES_B64).trim(), "base64").toString("utf8");
    if (decoded.trim()) {
      fs.writeFileSync(COOKIES_FILE, decoded, { mode: 0o600 });
      HAS_COOKIES = true;
    }
  } catch (e) {
    console.error("[cookies] 解码 YTDLP_COOKIES_B64 失败:", e.message);
  }
}

const jobs = new Map();
let activeCount = 0;

function detectPlatform(urlStr) {
  try {
    const h = new URL(urlStr).hostname.toLowerCase();
    if (h.includes("youtube.com") || h.includes("youtu.be")) return "YT";
    if (h.includes("facebook.com") || h.includes("fb.watch") || h.includes("fb.com")) return "FB";
    if (h.includes("instagram.com") || h.includes("instagr.am")) return "IG";
    if (h.includes("tiktok.com")) return "TK";
    if (h.includes("x.com") || h.includes("twitter.com")) return "X";
    return "WEB";
  } catch {
    return "WEB";
  }
}

function isSafePublicHttpUrl(rawUrl) {
  try {
    const u = new URL(String(rawUrl || "").trim());
    if (u.protocol !== "http:" && u.protocol !== "https:") return false;
    const host = u.hostname.toLowerCase();
    if (!host || host === "localhost" || host === "0.0.0.0" || host.endsWith(".local")) return false;
    if (/^127\./.test(host) || /^10\./.test(host) || /^192\.168\./.test(host) || /^169\.254\./.test(host)) return false;
    if (/^172\.(1[6-9]|2\d|3[0-1])\./.test(host)) return false;
    if (host === "::1" || host.startsWith("[::1]") || host.startsWith("fc") || host.startsWith("fd")) return false;
    return true;
  } catch {
    return false;
  }
}

function cleanJobFiles(job) {
  if (!job || !job.jobDir) return;
  try {
    if (fs.existsSync(job.jobDir)) fs.rmSync(job.jobDir, { recursive: true, force: true });
  } catch {}
}

setInterval(() => {
  const now = Date.now();
  for (const [id, job] of jobs.entries()) {
    if ((job.status === "done" || job.status === "error") && now - (job.finishedAt || job.createdAt) > CACHE_TTL_MS) {
      cleanJobFiles(job);
      jobs.delete(id);
    }
  }
}, 60 * 1000);

function sendJson(res, statusCode, payload) {
  res.writeHead(statusCode, {
    "Content-Type": "application/json; charset=utf-8",
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type, X-Access-Token",
    "Cache-Control": "no-store",
  });
  res.end(JSON.stringify(payload));
}

function readJsonBody(req, maxBytes = 64 * 1024) {
  return new Promise((resolve, reject) => {
    let raw = "";
    req.on("data", (chunk) => {
      raw += chunk.toString("utf8");
      if (raw.length > maxBytes) {
        reject(new Error("请求体过大"));
        req.destroy();
      }
    });
    req.on("end", () => {
      try {
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        reject(new Error("JSON 格式错误"));
      }
    });
    req.on("error", reject);
  });
}

function startDownloadJob(urlStr) {
  const id = crypto.randomBytes(8).toString("hex");
  const jobDir = path.join(CACHE_DIR, id);
  fs.mkdirSync(jobDir, { recursive: true });

  const platform = detectPlatform(urlStr);
  const job = {
    id,
    url: urlStr,
    platform,
    status: "running",
    progress: 5,
    stage: "正在解析视频链接...",
    filename: "",
    filePath: "",
    sizeBytes: 0,
    error: "",
    createdAt: Date.now(),
    finishedAt: 0,
    jobDir,
  };
  jobs.set(id, job);
  activeCount += 1;

  const outTpl = path.join(jobDir, `[${platform}]_%(title).60B_%(id)s.%(ext)s`);
  const args = [
    "--no-playlist",
    "--no-warnings",
    "--newline",
    "--js-runtimes",
    "node",
    "--max-filesize",
    `${MAX_SIZE_MB}M`,
    "-f",
    "bv*[ext=mp4]+ba[ext=m4a]/b[ext=mp4]/bv*+ba/b",
    "--merge-output-format",
    "mp4",
    "-o",
    outTpl,
  ];
  if (platform === "YT") {
    if (HAS_COOKIES) {
      args.push("--extractor-args", "youtube:player_client=web,tv");
    } else {
      args.push("--extractor-args", "youtube:player_client=android_vr,ios,android,web");
    }
  }
  if (PROXY_URL) {
    args.push("--proxy", PROXY_URL);
  }
  if (HAS_COOKIES && fs.existsSync(COOKIES_FILE)) {
    args.push("--cookies", COOKIES_FILE);
  }
  args.push(urlStr);

  const proc = spawn("yt-dlp", args);
  const errLines = [];

  const timer = setTimeout(() => {
    try { proc.kill("SIGKILL"); } catch {}
    job.status = "error";
    job.error = "下载超时（超过 4 分钟），请检查链接或稍后重试";
    job.finishedAt = Date.now();
  }, 4 * 60 * 1000);

  proc.stdout.on("data", (buf) => {
    const txt = buf.toString("utf8");
    const mPct = txt.match(/(\d+(?:\.\d+)?)%/);
    if (mPct) {
      const pct = Math.min(95, Math.max(10, Math.round(Number(mPct[1]))));
      job.progress = pct;
      job.stage = `正在拉取视频 (${pct}%)...`;
    } else if (/Merging formats/i.test(txt)) {
      job.progress = 96;
      job.stage = "正在合并高清音视频...";
    }
  });

  proc.stderr.on("data", (buf) => {
    const line = buf.toString("utf8").trim();
    if (line) errLines.push(line);
  });

  proc.on("close", (code) => {
    clearTimeout(timer);
    activeCount = Math.max(0, activeCount - 1);
    if (job.status === "error") {
      cleanJobFiles(job);
      return;
    }
    try {
      const files = fs
        .readdirSync(jobDir)
        .filter((f) => !f.endsWith(".part") && !f.endsWith(".ytdl"))
        .map((f) => ({ name: f, full: path.join(jobDir, f), stat: fs.statSync(path.join(jobDir, f)) }))
        .filter((x) => x.stat.isFile() && x.stat.size > 1024)
        .sort((a, b) => b.stat.size - a.stat.size);

      if (code === 0 && files.length > 0) {
        const picked = files[0];
        job.status = "done";
        job.progress = 100;
        job.stage = "下载完成，可点击保存";
        job.filename = picked.name;
        job.filePath = picked.full;
        job.sizeBytes = picked.stat.size;
        job.finishedAt = Date.now();
      } else {
        const rawErr = errLines.join(" | ").slice(0, 320);
        job.status = "error";
        job.error = /File is larger than max-filesize/i.test(rawErr)
          ? `视频体积超过 ${MAX_SIZE_MB}MB 上限`
          : /Sign in|login|cookies|not a bot|This content isn.?t available|Video unavailable/i.test(rawErr)
          ? "该平台视频触发了云服务器 IP 拦截或需要登录（" + rawErr.slice(0, 140) + "）"
          : rawErr || `下载失败（退出码 ${code}）`;
        job.finishedAt = Date.now();
        cleanJobFiles(job);
      }
    } catch (e) {
      job.status = "error";
      job.error = e.message || "处理文件失败";
      job.finishedAt = Date.now();
      cleanJobFiles(job);
    }
  });

  return job;
}

const HOME_HTML = `<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width,initial-scale=1" />
<title>在线视频下载（FB / IG / TikTok / YouTube）</title>
<style>
  body{margin:0;min-height:100vh;display:flex;align-items:center;justify-content:center;background:#0f172a;color:#e2e8f0;font-family:system-ui,-apple-system,sans-serif;padding:16px}
  .card{width:100%;max-width:560px;background:#1e293b;border:1px solid #334155;border-radius:16px;padding:22px;box-shadow:0 20px 50px rgba(0,0,0,.35)}
  h2{margin:0 0 6px;font-size:19px}
  .sub{font-size:13px;color:#94a3b8;margin-bottom:16px}
  input{width:100%;box-sizing:border-box;padding:12px 14px;border-radius:10px;border:1px solid #475569;background:#0f172a;color:#fff;font-size:14px;outline:none}
  button{margin-top:12px;width:100%;padding:12px;border:0;border-radius:10px;background:linear-gradient(135deg,#0ea5e9,#2563eb);color:#fff;font-size:15px;font-weight:700;cursor:pointer}
  button:disabled{opacity:.55;cursor:not-allowed}
  .status{margin-top:14px;font-size:13px;line-height:1.6;color:#cbd5e1;min-height:24px}
  .dl-link{display:inline-block;margin-top:10px;padding:10px 18px;border-radius:10px;background:#10b981;color:#fff;text-decoration:none;font-weight:700}
</style>
</head>
<body>
<div class="card">
  <h2>📥 在线视频下载（FB / IG / TikTok / YouTube）</h2>
  <div class="sub">云端免费引擎 · 支持手机和电脑直接解析高清 MP4</div>
  <input id="urlInp" placeholder="请粘贴视频链接..." />
  <button id="goBtn" onclick="startDl()">开始解析下载</button>
  <div class="status" id="st"></div>
</div>
<script>
async function startDl(){
  const url=document.getElementById('urlInp').value.trim();
  const st=document.getElementById('st');
  const btn=document.getElementById('goBtn');
  if(!url){st.textContent='请先粘贴视频链接';return;}
  btn.disabled=true; st.textContent='⏳ 正在提交云端解析...';
  try{
    const r=await fetch('/api/jobs',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({url})});
    const d=await r.json();
    if(!d.ok) throw new Error(d.error||'提交失败');
    const id=d.id;
    while(true){
      await new Promise(ok=>setTimeout(ok,1800));
      const jr=await fetch('/api/jobs/'+id);
      const jd=await jr.json();
      if(!jd.ok) throw new Error(jd.error||'查询失败');
      if(jd.status==='done'){
        const mb=(jd.sizeBytes/1024/1024).toFixed(2);
        st.innerHTML='✅ 解析完成：<b>'+jd.filename+'</b>（'+mb+' MB）<br><a class="dl-link" href="/api/file/'+id+'" download>💾 保存视频到本地</a>';
        break;
      }else if(jd.status==='error'){
        throw new Error(jd.error||'下载失败');
      }else{
        st.textContent='⏳ '+(jd.stage||'正在拉取...')+' ('+(jd.progress||10)+'%)';
      }
    }
  }catch(e){st.textContent='❌ '+e.message;}
  finally{btn.disabled=false;}
}
</script>
</body>
</html>`;

const server = http.createServer(async (req, res) => {
  if (req.method === "OPTIONS") {
    res.writeHead(204, {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type, X-Access-Token",
    });
    res.end();
    return;
  }

  const parsedUrl = new URL(req.url, `http://127.0.0.1:${PORT}`);
  const pathname = parsedUrl.pathname;

  if (req.method === "GET" && pathname === "/") {
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(HOME_HTML);
    return;
  }

  if (req.method === "GET" && pathname === "/api/health") {
    sendJson(res, 200, {
      ok: true,
      ytdlpReady: true,
      ffmpegReady: true,
      activeJobs: activeCount,
      maxConcurrent: MAX_CONCURRENT,
      maxFileSizeMb: MAX_SIZE_MB,
      needToken: Boolean(ACCESS_TOKEN),
      hasCookies: HAS_COOKIES,
    });
    return;
  }

  if (ACCESS_TOKEN && pathname.startsWith("/api/")) {
    const provided = String(req.headers["x-access-token"] || parsedUrl.searchParams.get("token") || "").trim();
    if (provided !== ACCESS_TOKEN) {
      sendJson(res, 401, { ok: false, error: "访问口令错误" });
      return;
    }
  }

  if (req.method === "POST" && pathname === "/api/jobs") {
    try {
      const body = await readJsonBody(req);
      const urlStr = String(body.url || "").trim();
      if (!isSafePublicHttpUrl(urlStr)) {
        sendJson(res, 400, { ok: false, error: "请填写有效的公开视频网址" });
        return;
      }
      if (activeCount >= MAX_CONCURRENT) {
        sendJson(res, 429, { ok: false, error: `当前排队较满（上限 ${MAX_CONCURRENT} 路），请稍等几秒再试` });
        return;
      }
      const job = startDownloadJob(urlStr);
      sendJson(res, 200, { ok: true, id: job.id, status: job.status, platform: job.platform });
    } catch (e) {
      sendJson(res, 500, { ok: false, error: e.message || "提交任务失败" });
    }
    return;
  }

  const mJob = pathname.match(/^\/api\/jobs\/([a-f0-9]+)$/);
  if (req.method === "GET" && mJob) {
    const job = jobs.get(mJob[1]);
    if (!job) {
      sendJson(res, 404, { ok: false, error: "任务不存在或已过期清理" });
      return;
    }
    sendJson(res, 200, {
      ok: true,
      id: job.id,
      status: job.status,
      progress: job.progress,
      stage: job.stage,
      platform: job.platform,
      filename: job.filename,
      sizeBytes: job.sizeBytes,
      error: job.error,
    });
    return;
  }

  const mFile = pathname.match(/^\/api\/file\/([a-f0-9]+)$/);
  if (req.method === "GET" && mFile) {
    const job = jobs.get(mFile[1]);
    if (!job || job.status !== "done" || !job.filePath || !fs.existsSync(job.filePath)) {
      sendJson(res, 404, { ok: false, error: "文件已过期清理，请重新解析" });
      return;
    }
    const stat = fs.statSync(job.filePath);
    const encodedName = encodeURIComponent(job.filename || "video.mp4");
    res.writeHead(200, {
      "Content-Type": "application/octet-stream",
      "Content-Length": stat.size,
      "Content-Disposition": `attachment; filename="video.mp4"; filename*=UTF-8''${encodedName}`,
      "Access-Control-Allow-Origin": "*",
      "Cache-Control": "no-store",
    });
    fs.createReadStream(job.filePath).pipe(res);
    return;
  }

  sendJson(res, 404, { ok: false, error: "接口不存在" });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Cloud Video Downloader listening on 0.0.0.0:${PORT}`);
});
