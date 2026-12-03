"use strict";

// Streamlit component protocol. Keep the original dashboard's API contract.
(() => {
  const pending = [];
  let active = null;
  let ready = false;
  let sequence = 0;
  let frameHeight;
  const channel = Array.from(window.crypto.getRandomValues(new Uint32Array(4)), value => value.toString(16).padStart(8, "0")).join("");
  const origin = window.location.origin;

  function post(type, fields = {}) {
    window.parent.postMessage({isStreamlitMessage: true, type, ...fields}, origin);
  }

  function sendNext() {
    if (!ready || active || !pending.length) return;
    active = pending.shift();
    const request = active;
    request.timer = setTimeout(() => {
      if (active !== request) return;
      active = null;
      request.reject(new Error("The dashboard server did not respond."));
      sendNext();
    }, request.verb === "state" ? 20000 : 120000);
    post("streamlit:setComponentValue", {
      value: {id: request.id, verb: request.verb, payload: request.payload},
      dataType: "json"
    });
  }

  function call(verb, payload = {}) {
    return new Promise((resolve, reject) => {
      pending.push({id: channel + "/" + (++sequence), verb, payload, resolve, reject});
      sendNext();
    });
  }

  function resize() {
    const height = Math.max(240, Math.floor(window.parent.visualViewport?.height ?? window.parent.innerHeight));
    if (height === frameHeight) return;
    frameHeight = height;
    post("streamlit:setFrameHeight", {height});
  }

  window.addEventListener("message", (event) => {
    if (event.source !== window.parent || event.origin !== origin || event.data?.type !== "streamlit:render") return;
    ready = true;
    const packet = event.data.args?.packet;
    if (active && packet?.id === active.id) {
      const request = active;
      active = null;
      clearTimeout(request.timer);
      request.resolve({ok: packet.ok, json: async () => packet.data});
    }
    resize();
    sendNext();
  });
  window.parent.addEventListener("resize", resize);
  window.parent.visualViewport?.addEventListener("resize", resize);
  post("streamlit:componentReady", {apiVersion: 1});
  resize();

  window.openingBellRequest = (path, options = {}) => path === "/api/state" ?
    call("state") : call("control", JSON.parse(options.body));

  document.addEventListener("click", async (event) => {
    const anchor = event.target.closest('a[href^="/stock-page?"]');
    if (!anchor) return;
    event.preventDefault();
    const symbol = new URL(anchor.href).searchParams.get("symbol");
    const tab = window.open("", "_blank");
    if (!tab) {
      window.location.assign("https://www.indmoney.com/stocks/all-stocks");
      return;
    }
    tab.opener = null;
    tab.document.title = "Find stock in INDmoney";
    tab.document.body.textContent = "Looking up " + symbol + " in INDmoney…";
    try {
      const response = await call("stock", {symbol});
      const {url} = await response.json();
      if (response.ok && typeof url === "string" && /^https:\/\/www\.indmoney\.com\/stocks\/[a-z0-9-]+-share-price$/.test(url)) {
        tab.location.replace(url);
        return;
      }
    } catch {
      // The standalone server also offers the directory if lookup fails.
    }
    tab.document.body.textContent = "A direct INDmoney page could not be verified for " + symbol + ". ";
    const link = tab.document.createElement("a");
    link.href = "https://www.indmoney.com/stocks/all-stocks";
    link.textContent = "Open the INDmoney stock directory";
    tab.document.body.append(link);
  });
})();
