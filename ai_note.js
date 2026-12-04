#!/usr/bin/env node
/**
 * 来源：从 ai-brain/server/ai.js 复制后改造（原项目保持不动）。
 *
 * 保留下来的部分：
 *   - DashScope 的 OpenAI 兼容端点、qwen-plus 模型
 *   - response_format 强制 JSON 输出
 *   - 密钥走环境变量，不落盘、不硬编码
 *   - 失败不拖垮主流程（重试 + 非零退出，由调用方决定跳过）
 *
 * 改动的部分：
 *   - 去掉 openai / npm 依赖，改用 Node 内置 https（服务器零 npm 安装）
 *   - 用途从「笔记摘要 + 标签 + 全量问答」改成「把当天站点数据写成一句观察」
 *   - 改成 CLI：stdin 收当天记录 JSON，stdout 输出一句话
 *
 * 一般由 collect.py 调用，也可单独试：
 *   echo '{"date":"2026-12-04","requests":83}' | DASHSCOPE_API_KEY=sk-xxx node ai_note.js
 *
 * 退出码：0 成功 / 2 未配置或输入不合法（调用方静默跳过）/ 1 调用失败
 */

const https = require('node:https');

const API_KEY = process.env.DASHSCOPE_API_KEY;
const BASE_URL = process.env.DASHSCOPE_BASE_URL || 'https://dashscope.aliyuncs.com/compatible-mode/v1';
const MODEL = process.env.DASHSCOPE_MODEL || 'qwen-plus';

const SYSTEM_PROMPT = [
  '你在为一个长期运行的个人站点写「今日一句」。',
  '我会给你这一天的访问数据，请用一句中文写出一个克制、具体、不夸张的观察，',
  '像在记录天气一样，30 字以内。不要罗列数字，不要总结，不要建议，不要用表情和感叹号。',
  '严格按 JSON 返回：{"note": "..."}',
].join('');

function post(payload) {
  return new Promise((resolve, reject) => {
    const body = JSON.stringify(payload);
    const url = new URL(BASE_URL + '/chat/completions');
    const req = https.request(url, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Authorization': `Bearer ${API_KEY}`,
        'Content-Length': Buffer.byteLength(body),
      },
      timeout: 20000,
    }, res => {
      let raw = '';
      res.setEncoding('utf8');
      res.on('data', chunk => raw += chunk);
      res.on('end', () => {
        if (res.statusCode < 200 || res.statusCode >= 300) {
          return reject(new Error(`HTTP ${res.statusCode}: ${raw.slice(0, 200)}`));
        }
        try { resolve(JSON.parse(raw)); } catch (e) { reject(new Error('响应不是合法 JSON')); }
      });
    });
    req.on('timeout', () => req.destroy(new Error('请求超时')));
    req.on('error', reject);
    req.write(body);
    req.end();
  });
}

async function callAI(day) {
  const response = await post({
    model: MODEL,
    messages: [
      { role: 'system', content: SYSTEM_PROMPT },
      { role: 'user', content: JSON.stringify(day) },
    ],
    response_format: { type: 'json_object' },
  });
  const content = response.choices?.[0]?.message?.content;
  if (!content) throw new Error('响应缺少内容');
  const note = JSON.parse(content).note;
  if (typeof note !== 'string' || !note.trim()) throw new Error('响应缺少 note');
  return note.trim();
}

async function main() {
  if (!API_KEY) {
    console.error('未设置 DASHSCOPE_API_KEY，跳过今日一句');
    process.exit(2);
  }
  let raw = '';
  process.stdin.setEncoding('utf8');
  for await (const chunk of process.stdin) raw += chunk;
  let day;
  try { day = JSON.parse(raw); } catch (e) {
    console.error('stdin 不是合法 JSON');
    process.exit(2);
  }

  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      const note = await callAI(day);
      process.stdout.write(note);
      return;
    } catch (error) {
      console.error(`第 ${attempt} 次生成失败: ${error.message}`);
      if (attempt < 3) await new Promise(r => setTimeout(r, 1000 * attempt));
    }
  }
  process.exit(1);
}

main();
