import theme from './theme.css'
import tokens from '../../design/theme.css'
import favicon from '../../design/favicon.svg'
import geist from '@fontsource-variable/geist/files/geist-latin-wght-normal.woff2'
import geistMono from '@fontsource-variable/geist-mono/files/geist-mono-latin-wght-normal.woff2'

const themeAssets = new Map([
  ['/pgderive-theme.css', [tokens + '\n' + theme, 'text/css; charset=utf-8']],
  ['/favicon.svg', [favicon, 'image/svg+xml']],
  ['/fonts/geist.woff2', [geist, 'font/woff2']],
  ['/fonts/geist-mono.woff2', [geistMono, 'font/woff2']],
])
const origin = 'https://13.140.231.151.sslip.io'

const publicPaths = new Set([
  '/',
  '/index.html',
  '/storefront.css',
  '/metrics.css',
  '/history.css',
  '/supabase.js',
  '/storefront.js',
  '/metrics.js',
  '/history.js',
  '/config.json',
  '/activity.json',
  '/metrics.json',
  '/metrics-history.json',
  '/metrics-history-top10.json',
  '/rest/v1/product_totals',
  '/rest/v1/product_top10',
  '/realtime/v1/websocket',
])

export default {
  async fetch(request) {
    if (request.method !== 'GET' && request.method !== 'HEAD') {
      return new Response('Method not allowed', { status: 405, headers: { Allow: 'GET, HEAD' } })
    }

    const url = new URL(request.url)
    const asset = themeAssets.get(url.pathname)
    if (asset) {
      const [body, contentType] = asset
      return new Response(request.method === 'HEAD' ? null : body, {
        headers: { 'Content-Type': contentType },
      })
    }
    if (!publicPaths.has(url.pathname)) {
      return new Response('Not found', { status: 404 })
    }

    const upstream = new URL(origin)
    upstream.pathname = url.pathname
    upstream.search = url.search
    const forwarded = url.pathname.startsWith('/rest/')
      ? ['accept', 'accept-profile', 'apikey', 'authorization']
      : ['accept', 'connection', 'upgrade', 'sec-websocket-key', 'sec-websocket-version', 'sec-websocket-protocol']
    const headers = new Headers()
    for (const name of forwarded) {
      const value = request.headers.get(name)
      if (value !== null) headers.set(name, value)
    }
    const response = await fetch(upstream, { method: request.method, headers, redirect: 'manual' })

    if (request.method === 'GET' && response.ok && response.headers.get('content-type')?.includes('text/html')) {
      return new HTMLRewriter()
        .on('head', {
          element(head) {
            head.append('<link rel="stylesheet" href="/pgderive-theme.css"><link rel="icon" type="image/svg+xml" href="/favicon.svg">', { html: true })
          },
        })
        .on('a[href]', {
          element(link) {
            const href = link.getAttribute('href')
            if (!URL.canParse(href, upstream)) return
            const hostname = new URL(href, upstream).hostname.replace(/\.$/, '')
            if (hostname === 'github.com' || hostname.endsWith('.github.com')) {
              link.removeAttribute('href')
            }
          },
        })
        .transform(response)
    }
    return response
  },
}
