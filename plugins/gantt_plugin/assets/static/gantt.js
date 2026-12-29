/* Gantt plugin: accessible tooltips + timeline zoom. No external dependencies. */
(function () {
  'use strict';

  var tooltipEl = null;
  var activeTarget = null;

  function ensureTooltip() {
    if (tooltipEl) {
      return tooltipEl;
    }
    tooltipEl = document.createElement('div');
    tooltipEl.className = 'gantt-tooltip';
    tooltipEl.setAttribute('role', 'tooltip');
    tooltipEl.setAttribute('aria-hidden', 'true');
    document.body.appendChild(tooltipEl);
    return tooltipEl;
  }

  function makeEl(tag, className) {
    var el = document.createElement(tag);
    if (className) {
      el.className = className;
    }
    return el;
  }

  function fillTooltip(data) {
    var tip = ensureTooltip();
    tip.textContent = '';

    var head = makeEl('div', 'gantt-tooltip-head');
    var dot = makeEl('span', 'gantt-tooltip-dot');
    dot.style.setProperty('--tip-color', data.color || '#38bdf8');
    head.appendChild(dot);

    var titles = makeEl('div', 'gantt-tooltip-titles');
    var title = makeEl('div', 'gantt-tooltip-title');
    title.textContent = data.title || '';
    titles.appendChild(title);
    if (data.subtitle) {
      var subtitle = makeEl('div', 'gantt-tooltip-subtitle');
      subtitle.textContent = data.subtitle;
      titles.appendChild(subtitle);
    }
    head.appendChild(titles);
    tip.appendChild(head);

    var rows = data.rows || [];
    if (rows.length) {
      var grid = makeEl('div', 'gantt-tooltip-rows');
      for (var i = 0; i < rows.length; i += 1) {
        var row = rows[i];
        if (!row || row.length < 2) {
          continue;
        }
        var label = makeEl('div', 'gantt-tooltip-label');
        label.textContent = row[0];
        var value = makeEl('div', 'gantt-tooltip-value');
        value.textContent = row[1];
        grid.appendChild(label);
        grid.appendChild(value);
      }
      tip.appendChild(grid);
    }
  }

  function positionTooltip(x, y) {
    if (!tooltipEl || !tooltipEl.classList.contains('is-visible')) {
      return;
    }
    var rect = tooltipEl.getBoundingClientRect();
    var vw = window.innerWidth || document.documentElement.clientWidth;
    var vh = window.innerHeight || document.documentElement.clientHeight;
    var gap = 14;
    var pad = 10;

    var left = x + gap;
    if (left + rect.width > vw - pad) {
      left = x - rect.width - gap;
    }
    if (left < pad) {
      left = pad;
    }
    if (left + rect.width > vw - pad) {
      left = Math.max(pad, vw - rect.width - pad);
    }

    var top = y + 16;
    if (top + rect.height > vh - pad) {
      top = y - rect.height - 14;
    }
    if (top < pad) {
      top = pad;
    }

    tooltipEl.style.left = Math.round(left) + 'px';
    tooltipEl.style.top = Math.round(top) + 'px';
  }

  function hideTooltip() {
    activeTarget = null;
    if (tooltipEl) {
      tooltipEl.classList.remove('is-visible');
      tooltipEl.setAttribute('aria-hidden', 'true');
    }
  }

  function showTooltipFor(target, x, y) {
    var raw = target.getAttribute('data-tip');
    if (!raw) {
      return;
    }
    var data;
    try {
      data = JSON.parse(raw);
    } catch (err) {
      return;
    }
    activeTarget = target;
    fillTooltip(data);
    tooltipEl.classList.add('is-visible');
    tooltipEl.setAttribute('aria-hidden', 'false');
    positionTooltip(x, y);
  }

  function closestBar(node) {
    if (!node || !node.closest) {
      return null;
    }
    return node.closest('.gantt-bar[data-tip]');
  }

  function initTooltips() {
    document.addEventListener('mouseover', function (event) {
      var target = closestBar(event.target);
      if (!target) {
        return;
      }
      if (activeTarget !== target) {
        showTooltipFor(target, event.clientX, event.clientY);
      }
    });

    document.addEventListener('mousemove', function (event) {
      if (!activeTarget) {
        return;
      }
      positionTooltip(event.clientX, event.clientY);
    });

    document.addEventListener('mouseout', function (event) {
      var target = closestBar(event.target);
      if (!target) {
        return;
      }
      var related = event.relatedTarget;
      if (related && target.contains(related)) {
        return;
      }
      if (activeTarget === target) {
        hideTooltip();
      }
    });

    document.addEventListener('focusin', function (event) {
      var target = closestBar(event.target);
      if (!target) {
        return;
      }
      var rect = target.getBoundingClientRect();
      showTooltipFor(target, rect.left + rect.width / 2, rect.bottom);
    });

    document.addEventListener('focusout', function (event) {
      var target = closestBar(event.target);
      if (target && activeTarget === target) {
        hideTooltip();
      }
    });

    document.addEventListener('click', function (event) {
      var target = closestBar(event.target);
      if (!target) {
        return;
      }
      var rect = target.getBoundingClientRect();
      showTooltipFor(target, rect.left + rect.width / 2, rect.bottom);
    });

    document.addEventListener('keydown', function (event) {
      if (event.key === 'Escape' || event.keyCode === 27) {
        hideTooltip();
      }
    });

    window.addEventListener(
      'scroll',
      function () {
        if (activeTarget) {
          hideTooltip();
        }
      },
      true
    );

    window.addEventListener('resize', function () {
      if (activeTarget) {
        hideTooltip();
      }
    });
  }

  function initZoom() {
    var scroll = document.getElementById('gantt-scroll');
    var chart = document.getElementById('gantt-chart');
    if (!scroll || !chart) {
      return;
    }

    var buttons = Array.prototype.slice.call(document.querySelectorAll('.gantt-zoom-btn'));
    var currentZoom = 1;
    var resizeTimer = null;

    function minChartWidth() {
      var value = parseFloat(window.getComputedStyle(chart).minWidth);
      return isNaN(value) ? 1040 : value;
    }

    function updateBarLabels() {
      var bars = chart.querySelectorAll('.gantt-bar');
      for (var i = 0; i < bars.length; i += 1) {
        var label = bars[i].querySelector('.gantt-bar-label');
        if (!label) {
          continue;
        }
        var text = (label.textContent || '').trim();
        var needed = Math.min(140, Math.max(34, text.length * 6.4 + 16));
        if (bars[i].offsetWidth >= needed && bars[i].offsetHeight >= 9) {
          bars[i].classList.add('has-label');
        } else {
          bars[i].classList.remove('has-label');
        }
      }
    }

    function updateButtons() {
      for (var i = 0; i < buttons.length; i += 1) {
        var buttonZoom = parseFloat(buttons[i].getAttribute('data-zoom')) || 1;
        var isActive = Math.abs(buttonZoom - currentZoom) < 0.001;
        buttons[i].classList.toggle('is-active', isActive);
        buttons[i].setAttribute('aria-pressed', isActive ? 'true' : 'false');
      }
    }

    function applyZoom(zoom) {
      currentZoom = zoom;
      var base = Math.max(scroll.clientWidth, minChartWidth());
      if (zoom === 1) {
        chart.style.width = '';
        scroll.scrollLeft = 0;
      } else {
        chart.style.width = Math.round(base * zoom) + 'px';

        var labelEl = chart.querySelector('.gantt-head-label');
        var labelW = labelEl ? labelEl.getBoundingClientRect().width : 300;
        var trackW = chart.clientWidth - labelW;
        var visibleW = Math.max(scroll.clientWidth - labelW, 120);
        var focus = parseFloat(chart.getAttribute('data-focus-pct'));
        if (isNaN(focus)) {
          focus = 50;
        }
        focus = Math.max(0, Math.min(100, focus));

        var target = trackW * (focus / 100) - visibleW / 2;
        var maxScroll = Math.max(0, scroll.scrollWidth - scroll.clientWidth);
        scroll.scrollLeft = Math.max(0, Math.min(maxScroll, target));
      }
      updateButtons();
      updateBarLabels();
    }

    buttons.forEach(function (button) {
      button.addEventListener('click', function () {
        applyZoom(parseFloat(button.getAttribute('data-zoom')) || 1);
      });
    });

    window.addEventListener('resize', function () {
      window.clearTimeout(resizeTimer);
      resizeTimer = window.setTimeout(function () {
        if (currentZoom > 1) {
          applyZoom(currentZoom);
        } else {
          updateBarLabels();
        }
      }, 120);
    });

    updateBarLabels();

    // Small hook used by the verification script / browser console.
    window.__ganttDebug = {
      getZoom: function () {
        return currentZoom;
      },
      applyZoom: applyZoom,
      refreshLabels: updateBarLabels
    };
  }

  /* Scale row height to the viewport so a busy day (~50 runs) fits on screen
     without inner scrolling; beyond that the list scrolls at the minimum
     row height. Only the main run feed is auto-fitted. */
  function initAutoFit() {
    var scroll = document.getElementById('gantt-scroll');
    var chart = document.getElementById('gantt-chart');
    var page = document.querySelector('.gantt-page');
    if (!scroll || !chart || !page || !chart.querySelector('.gantt-run-row')) {
      return;
    }
    var head = chart.querySelector('.gantt-head');
    var card = chart.closest('.gantt-card');
    var foot = card ? card.querySelector('.gantt-card-foot') : null;
    var MIN_ROW = 10;
    var NORMAL_ROW = 46;
    var COMPACT_ROW = 45;
    var DENSE_ROW = 24;
    var currentRowH = NORMAL_ROW;
    var timer = null;

    function fit() {
      var count = chart.querySelectorAll('.gantt-run-row').length;
      if (!count) {
        return;
      }
      chart.classList.add('gantt--fit');
      // Two passes: switching a density tier changes the axis/footer height,
      // which changes the space left for rows.
      for (var pass = 0; pass < 2; pass += 1) {
        var axisH = head ? head.offsetHeight : 0;
        var footH = foot ? foot.offsetHeight : 0;
        var pad = parseFloat(window.getComputedStyle(page).paddingBottom) || 0;
        var top = scroll.getBoundingClientRect().top + (window.pageYOffset || 0);
        var avail = window.innerHeight - top - footH - pad - 6;
        var rowH = Math.floor((avail - axisH) / count);
        currentRowH = Math.max(MIN_ROW, Math.min(NORMAL_ROW, rowH));
        page.classList.toggle('gantt--compact', currentRowH < COMPACT_ROW);
        page.classList.toggle('gantt--dense', currentRowH < DENSE_ROW);
        chart.style.setProperty('--gantt-row-h', currentRowH + 'px');
      }
      // Cap by the laid-out chart height: Chromium's scrollHeight reports a few
      // phantom px of overflow for the sticky axis, so it is not used here.
      var borders = scroll.offsetHeight - scroll.clientHeight;
      scroll.style.maxHeight = Math.max(120, Math.min(avail, chart.offsetHeight + borders)) + 'px';
      if (window.__ganttDebug && window.__ganttDebug.refreshLabels) {
        window.__ganttDebug.refreshLabels();
      }
    }

    window.addEventListener('resize', function () {
      window.clearTimeout(timer);
      timer = window.setTimeout(fit, 120);
    });
    window.addEventListener('load', fit);

    if (window.__ganttDebug) {
      window.__ganttDebug.refit = fit;
      window.__ganttDebug.getRowHeight = function () {
        return currentRowH;
      };
    }

    fit();
  }

  function init() {
    initTooltips();
    initZoom();
    initAutoFit();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
