// The window's zoom: Ctrl (Cmd on a Mac) with + or - or the wheel, and with 0 for none. Tauri
// has hotkeys of its own for this (`zoomHotkeysEnabled`), but they keep the level in a
// variable that goes with the window; here it's remembered in the page's storage, like the
// rest of how the window looks, and put back when the app starts.
import { getCurrentWebview } from '@tauri-apps/api/webview'

const KEY = 'zoom'
const STEP = 0.1
const [LEAST, MOST] = [0.5, 3]

function remembered(): number {
  try {
    const level = Number(localStorage.getItem(KEY))
    return level >= LEAST && level <= MOST ? level : 1
  } catch {
    return 1
  }
}

let level = remembered()

function apply() {
  getCurrentWebview()
    .setZoom(level)
    .catch(() => {})
}

function zoom(to: number) {
  // steps of a tenth add up to something a hair off a tenth
  level = Math.round(Math.min(MOST, Math.max(LEAST, to)) * 10) / 10
  try {
    localStorage.setItem(KEY, String(level))
  } catch {
    // storage that's full or switched off costs the zoom its memory, nothing else
  }
  apply()
}

/** Zooms the window as it was left, and from then on by the keys and the wheel. */
export function watchZoom() {
  if (level !== 1) apply()
  const held = (e: KeyboardEvent | WheelEvent) => (/Mac/.test(navigator.userAgent) ? e.metaKey : e.ctrlKey)
  window.addEventListener('keydown', (e) => {
    if (!held(e)) return
    if (e.key === '+' || e.key === '=') zoom(level + STEP)
    else if (e.key === '-') zoom(level - STEP)
    else if (e.key === '0') zoom(1)
    else return
    e.preventDefault()
  })
  window.addEventListener(
    'wheel',
    (e) => {
      if (!held(e)) return
      e.preventDefault()
      zoom(level + (e.deltaY < 0 ? STEP : -STEP))
    },
    { passive: false },
  )
}
