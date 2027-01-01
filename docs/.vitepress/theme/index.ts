// SPDX-License-Identifier: Apache-2.0
import type { Theme } from 'vitepress'
import DefaultTheme from 'vitepress/theme'
import './style.css'

// Where page views and GitHub clicks are counted, without cookies. A build without it counts nothing.
const collect = import.meta.env.VITE_STATS_URL

function track(name: 'pageview' | 'github_click') {
  navigator.sendBeacon(collect, JSON.stringify({ name, path: location.pathname, referrer: document.referrer }))
}

export default {
  extends: DefaultTheme,
  enhanceApp({ router }) {
    if (!collect || typeof window === 'undefined') return
    let seen = ''
    // Runs on the first load too; a jump within a page is not another view.
    router.onAfterRouteChange = () => {
      if (location.pathname !== seen) track('pageview')
      seen = location.pathname
    }
    // "auxclick" is the middle button, which opens the link in a new tab.
    for (const type of ['click', 'auxclick']) {
      document.addEventListener(type, (event) => {
        const link = (event.target as Element).closest('a')
        const repo = 'https://github.com/juanma2704/stair'
        if ((event as MouseEvent).button < 2 && link?.href.toLowerCase().startsWith(repo)) track('github_click')
      }, true)
    }
  },
} satisfies Theme
