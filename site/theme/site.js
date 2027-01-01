// Theme switch, copy buttons, and the journal replay on the landing page.
(function () {
  var root = document.documentElement;
  var button = document.querySelector(".theme");
  if (button) {
    button.addEventListener("click", function () {
      var dark = root.dataset.theme
        ? root.dataset.theme === "dark"
        : window.matchMedia("(prefers-color-scheme: dark)").matches;
      root.dataset.theme = dark ? "light" : "dark";
      try { localStorage.setItem("truso-theme", root.dataset.theme); } catch (e) { /* private mode */ }
    });
  }

  document.querySelectorAll(".copy").forEach(function (copy) {
    copy.addEventListener("click", function () {
      var code = copy.closest(".code").querySelector("code").innerText;
      navigator.clipboard.writeText(code).then(function () {
        copy.textContent = "Copied";
        setTimeout(function () { copy.textContent = "Copy"; }, 1600);
      });
    });
  });

  var journal = document.querySelector(".journal");
  if (!journal) return;
  var lines = Array.prototype.slice.call(journal.querySelectorAll("li"));
  var timers = [];
  function play() {
    timers.forEach(clearTimeout);
    timers = [];
    lines.forEach(function (line) { line.classList.add("wait"); });
    var at = 300;
    lines.forEach(function (line) {
      at += line.classList.contains("j-kill") || line.classList.contains("j-start") ? 800 : 260;
      timers.push(setTimeout(function () { line.classList.remove("wait"); }, at));
    });
  }
  var still = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
  if (!still) play();
  journal.querySelector(".replay").addEventListener("click", play);
})();
