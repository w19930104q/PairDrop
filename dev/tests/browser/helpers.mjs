import { chromium } from 'playwright-core';

export const EXECUTABLE = process.env.HOME + '/.cache/ms-playwright/chromium_headless_shell-1148/chrome-linux/headless_shell';
export const BASE = 'http://127.0.0.1:3999';

export function check(results, name, cond, extra = '') {
    results.push({ name, ok: !!cond, extra });
    console.log(`${cond ? '  ok -' : 'FAIL -'} ${name} ${extra}`);
}

export async function launch() {
    return chromium.launch({
        executablePath: EXECUTABLE,
        headless: true,
        args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage', '--no-proxy-server']
    });
}

export async function newPage(browser) {
    const context = await browser.newContext();
    const page = await context.newPage();
    await page.goto(BASE, { waitUntil: 'domcontentloaded' });
    return { context, page };
}

export async function waitForPeerCount(page, count, timeout = 5000) {
    await page.waitForFunction(n => document.querySelectorAll('x-peers x-peer').length === n, count, { timeout });
}

export async function peerNames(page) {
    return page.$$eval('x-peers x-peer .name', els => els.map(e => e.textContent));
}

export async function peerIds(page) {
    return page.$$eval('x-peers x-peer', els => els.map(e => e.id));
}
