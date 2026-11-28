/* Ziva Apps — language switch. English is the default.
   The header button switches the whole page between English and Urdu.
   Urdu uses Urdu script; numbers stay in English digits (1, 2, 3). */
(function () {
  "use strict";
  var KEY = "ziva-lang";

  function setLang(lang) {
    if (lang !== "ur") { lang = "en"; }
    var html = document.documentElement;
    html.setAttribute("lang", lang);
    html.setAttribute("dir", lang === "ur" ? "rtl" : "ltr");
    try { localStorage.setItem(KEY, lang); } catch (e) { /* private mode: ignore */ }

    var els = document.querySelectorAll("[data-en]");
    for (var i = 0; i < els.length; i++) {
      var el = els[i];
      var val = el.getAttribute(lang === "ur" ? "data-ur" : "data-en");
      if (val === null || val === "") { continue; }
      if (el.hasAttribute("data-html")) { el.innerHTML = val; }
      else { el.textContent = val; }
    }
    var ph = document.querySelectorAll("[data-en-ph]");
    for (var j = 0; j < ph.length; j++) {
      var p = ph[j];
      var pv = p.getAttribute(lang === "ur" ? "data-ur-ph" : "data-en-ph");
      if (pv !== null) { p.setAttribute("placeholder", pv); }
    }
    var btns = document.querySelectorAll("[data-lang-btn]");
    for (var k = 0; k < btns.length; k++) {
      btns[k].setAttribute("aria-pressed", btns[k].getAttribute("data-lang-btn") === lang ? "true" : "false");
    }
    var title = document.querySelector("title[data-en]");
    if (title) {
      var tv = title.getAttribute(lang === "ur" ? "data-ur" : "data-en");
      if (tv) { title.textContent = tv; }
    }
  }

  function init() {
    var saved = "en";
    try { saved = localStorage.getItem(KEY) || "en"; } catch (e) { saved = "en"; }
    setLang(saved);
    var btns = document.querySelectorAll("[data-lang-btn]");
    for (var i = 0; i < btns.length; i++) {
      btns[i].addEventListener("click", function () {
        setLang(this.getAttribute("data-lang-btn"));
      });
    }
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
