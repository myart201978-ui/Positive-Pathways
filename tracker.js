/**
 * Positive-Pathways Analytics — front-end tracker.
 *
 * Embed this on https://positive-pathways.online (e.g. just before </body>):
 *   <script src="/tracker.js"></script>
 *
 * It sends one "pageview" event on load, and exposes a global trackEvent()
 * function for manual events such as button clicks:
 *   <button onclick="trackEvent('signup')">Sign up</button>
 *
 * All network calls are wrapped in try/catch and never throw, so a down or
 * slow analytics server can never break the host page.
 */
(function () {
  'use strict';

  // Change this to your live server URL (no trailing slash on the domain part).
  var TRACKER_ENDPOINT = 'https://YOUR_SERVER_URL/api/track';

  function sendEvent(eventType) {
    try {
      var payload = {
        timestamp: new Date().toISOString(),
        page: window.location.href,
        referrer: document.referrer || '',
        eventType: eventType,
      };

      // keepalive lets the request survive a page unload (useful for clicks
      // that navigate away). Falls back gracefully if unsupported.
      fetch(TRACKER_ENDPOINT, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
        keepalive: true,
      }).catch(function (err) {
        // Network/CORS errors land here — log, never throw.
        console.error('[tracker] Failed to send event:', err);
      });
    } catch (err) {
      console.error('[tracker] Unexpected error building event:', err);
    }
  }

  // Expose a global for manual event tracking.
  window.trackEvent = function (eventName) {
    sendEvent(eventName || 'custom');
  };

  // Auto-fire a pageview once the DOM is ready.
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', function () {
      sendEvent('pageview');
    });
  } else {
    sendEvent('pageview');
  }
})();
