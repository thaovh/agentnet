(function () {
  var main = document.getElementById('main');
  var live = document.getElementById('live');
  function load() {
    fetch('/dashboard/fragment', { credentials: 'same-origin' })
      .then(function (r) { if (r.status === 401) { location.reload(); return ''; } return r.text(); })
      .then(function (h) { if (h) main.innerHTML = h; });
  }
  function connect() {
    var ws = new WebSocket((location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/dashboard/ws');
    ws.onopen = function () { live.textContent = 'trực tiếp'; live.className = 'pill on'; load(); };
    ws.onmessage = load;
    ws.onclose = function () { live.textContent = 'mất kết nối'; live.className = 'pill off'; setTimeout(connect, 3000); };
  }
  load(); connect();
})();
