(() => {
  const $ = (id) => document.getElementById(id);
  let state = null;
  let selectedSubId = 1001;
  let subscribersInitialized = false;
  let mixInitialized = false;
  let scenariosRendered = false;

  const fmtUsd = (micros) => '$' + ((Number(micros) || 0) / 1_000_000).toFixed(2);
  const fmtMs = (us) => ((Number(us) || 0) / 1000).toFixed(2);
  const esc = (v) => String(v ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

  async function api(url, method = 'GET', body = null) {
    const opts = { method, headers: {} };
    if (body !== null) {
      opts.headers['Content-Type'] = 'application/json';
      opts.body = JSON.stringify(body);
    }
    const r = await fetch(url, opts);
    return r.json();
  }

  // Tab switching
  document.querySelectorAll('.tab').forEach((btn) => {
    btn.addEventListener('click', () => {
      document.querySelectorAll('.tab').forEach((b) => b.classList.remove('active'));
      document.querySelectorAll('.tab-panel').forEach((p) => p.classList.remove('active'));
      btn.classList.add('active');
      $('tab-' + btn.dataset.tab).classList.add('active');
      if (btn.dataset.tab === 'subscriber') loadSubscriber(selectedSubId);
    });
  });

  // Persistent Simulator Controls
  $('simToggleBtn').addEventListener('click', async () => {
    const running = !!(state && state.simulator && state.simulator.running);
    await api('/api/simulator/toggle', 'POST', { running: !running });
    refreshDashboard();
  });

  let tpsTimer = null;
  $('tpsSlider').addEventListener('input', (e) => {
    const val = Number(e.target.value);
    $('tpsVal').textContent = val;
    clearTimeout(tpsTimer);
    tpsTimer = setTimeout(() => {
      api('/api/simulator/config', 'POST', {
        targetTps: val,
        roamPct: Number($('mixRoam').value),
        transferPct: Number($('mixTransfer').value),
        voicePct: Number($('mixVoice').value),
      });
    }, 150);
  });

  document.querySelectorAll('.pill[data-scenario]').forEach((btn) => {
    btn.addEventListener('click', async () => {
      await api('/api/simulator/scenario', 'POST', { scenarioId: btn.dataset.scenario });
      refreshDashboard();
    });
  });

  $('stopScenarioBtn').addEventListener('click', async () => {
    await api('/api/simulator/scenario', 'POST', { scenarioId: 'STOP' });
    refreshDashboard();
  });

  $('reconnectBtn').addEventListener('click', async () => {
    $('reconnectBtn').textContent = '↻ Connecting...';
    await api('/api/cluster/reconnect', 'POST', {});
    $('reconnectBtn').textContent = '↻ Reconnect';
    refreshDashboard();
  });

  // Traffic mix sliders
  ['mixRoam', 'mixTransfer', 'mixVoice'].forEach((id) => {
    $(id).addEventListener('input', (e) => {
      $(id + 'Val').textContent = e.target.value + '%';
    });
  });
  $('saveMixBtn').addEventListener('click', async () => {
    await api('/api/simulator/config', 'POST', {
      targetTps: Number($('tpsSlider').value),
      roamPct: Number($('mixRoam').value),
      transferPct: Number($('mixTransfer').value),
      voicePct: Number($('mixVoice').value),
    });
    $('saveMixBtn').textContent = 'Saved ✓';
    setTimeout(() => { $('saveMixBtn').textContent = 'Apply Mix'; }, 1000);
  });

  // Benchmark
  $('runBenchBtn').addEventListener('click', async () => {
    const btn = $('runBenchBtn');
    btn.disabled = true;
    btn.textContent = 'Running...';
    try {
      await api('/api/benchmark', 'POST', {
        label: $('benchLabel').value || '',
        totalRequests: Number($('benchCount').value),
        concurrency: Number($('benchConc').value),
        multiPartPct: Number($('benchMp').value),
        hotKeyPct: Number($('benchHk').value),
      });
      await refreshDashboard();
    } finally {
      btn.disabled = false;
      btn.textContent = 'Run Benchmark';
    }
  });

  // Subscriber inspector actions
  $('subSelect').addEventListener('change', (e) => {
    selectedSubId = Number(e.target.value);
    loadSubscriber(selectedSubId);
  });
  $('inspectBtn').addEventListener('click', () => loadSubscriber(selectedSubId));

  $('manualReserveBtn').addEventListener('click', async () => {
    const svc = $('manualSvc').value;
    const res = await api('/api/reserve', 'POST', {
      subscriberId: selectedSubId,
      serviceType: svc,
      towerId: $('manualTower').value,
      requestedUnits: svc === 'DATA' ? 1024 : 120,
    });
    $('manualResult').textContent = `${res.decision} (${res.policyReason}) · ${fmtMs(res.latencyUs)} ms · win=${res.windowEventCount}`;
    loadSubscriber(selectedSubId);
    refreshDashboard();
  });

  $('manualTopUpBtn').addEventListener('click', async () => {
    await api('/api/topup', 'POST', { subscriberId: selectedSubId, addMicros: 25_000_000, addDataKb: 5_242_880, addVoiceSec: 7200 });
    $('manualResult').textContent = 'Topped up +$25.00 / 5 GB ✓';
    loadSubscriber(selectedSubId);
  });

  $('manualTransferBtn').addEventListener('click', async () => {
    const target = selectedSubId >= 1040 ? 1001 : selectedSubId + 1;
    const tr = await api('/api/transfer', 'POST', { fromSubscriberId: selectedSubId, toSubscriberId: target, amountMicros: 1_000_000, quotaKb: 4096 });
    $('manualResult').textContent = `${tr.status} → SUB-${target} · ${fmtMs(tr.latencyUs)} ms`;
    loadSubscriber(selectedSubId);
    refreshDashboard();
  });

  // SQL Lab
  document.querySelectorAll('.pill[data-sql]').forEach((b) => {
    b.addEventListener('click', () => {
      $('sqlInput').value = b.dataset.sql;
      executeSql();
    });
  });
  $('runSqlBtn').addEventListener('click', executeSql);

  async function executeSql() {
    const res = await api('/api/sql', 'POST', { sql: $('sqlInput').value });
    $('sqlMeta').textContent = res.error ? 'ERROR' : `${res.rowCount} rows · ${fmtMs(res.latencyUs)} ms`;
    if (res.error) {
      $('sqlOutput').innerHTML = `<div class="log-item rose">${esc(res.error)}</div>`;
      return;
    }
    const cols = res.columns || [];
    const rows = res.rows || [];
    $('sqlOutput').innerHTML = `<table><thead><tr>${cols.map((c) => `<th>${esc(c)}</th>`).join('')}</tr></thead>` +
      `<tbody>${rows.map((r) => `<tr>${r.map((v) => `<td class="mono">${esc(v)}</td>`).join('')}</tr>`).join('')}</tbody></table>`;
  }

  $('testStreamBtn').addEventListener('click', async () => {
    await api('/api/stream/test', 'POST', {});
    refreshDashboard();
  });

  // SVG Chart Renderers
  function renderTpsChart(series) {
    const svg = $('tpsChart');
    const W = 720, H = 220, padL = 36, padR = 10, padT = 14, padB = 26;
    const cw = W - padL - padR, ch = H - padT - padB;
    const maxVal = Math.max(10, ...series.map((d) => d.total || 0));
    const bw = cw / Math.max(1, series.length);
    let out = '';
    for (let g = 0; g <= 4; g++) {
      const y = padT + ch - (ch * g) / 4;
      const v = Math.round((maxVal * g) / 4);
      out += `<line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="#1e2d4a" stroke-dasharray="3,3" />`;
      out += `<text x="${padL - 5}" y="${y + 4}" text-anchor="end" font-size="10" fill="#8ca0bf" font-family="monospace">${v}</text>`;
    }
    series.forEach((d, i) => {
      const x = padL + i * bw + 1;
      const w = Math.max(2, bw - 2);
      const stack = [
        [d.granted || 0, '#10b981'],
        [d.surcharge || 0, '#38bdf8'],
        [d.throttled || 0, '#f59e0b'],
        [(d.blocked || 0) + (d.rejected || 0), '#f43f5e'],
      ];
      let curY = padT + ch;
      stack.forEach(([val, color]) => {
        if (val <= 0) return;
        const h = (val / maxVal) * ch;
        curY -= h;
        out += `<rect x="${x.toFixed(1)}" y="${curY.toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" fill="${color}" rx="1"/>`;
      });
    });
    out += `<text x="${padL}" y="${H - 6}" font-size="10" fill="#8ca0bf">-60s</text>`;
    out += `<text x="${W - padR}" y="${H - 6}" text-anchor="end" font-size="10" fill="#8ca0bf">now</text>`;
    svg.innerHTML = out;
  }

  function renderLatChart(series) {
    const svg = $('latChart');
    const W = 720, H = 220, padL = 42, padR = 10, padT = 14, padB = 26;
    const cw = W - padL - padR, ch = H - padT - padB;
    const sp = series.map((d) => (d.spAvgUs || 0) / 1000);
    const mp = series.map((d) => (d.mpAvgUs || 0) / 1000);
    const maxVal = Math.max(2, ...sp, ...mp);
    let out = '';
    for (let g = 0; g <= 4; g++) {
      const y = padT + ch - (ch * g) / 4;
      const v = ((maxVal * g) / 4).toFixed(1);
      out += `<line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="#1e2d4a" stroke-dasharray="3,3" />`;
      out += `<text x="${padL - 5}" y="${y + 4}" text-anchor="end" font-size="10" fill="#8ca0bf" font-family="monospace">${v}</text>`;
    }
    const linePath = (arr, color) => {
      const pts = arr.map((v, i) => {
        const x = padL + (i / Math.max(1, arr.length - 1)) * cw;
        const y = padT + ch - (v / maxVal) * ch;
        return `${x.toFixed(1)},${y.toFixed(1)}`;
      }).join(' ');
      return `<polyline fill="none" stroke="${color}" stroke-width="2.2" points="${pts}" />`;
    };
    out += linePath(sp, '#22d3ee');
    out += linePath(mp, '#a78bfa');
    out += `<text x="${padL}" y="${H - 6}" font-size="10" fill="#8ca0bf">-60s</text>`;
    out += `<text x="${W - padR}" y="${H - 6}" text-anchor="end" font-size="10" fill="#8ca0bf">now</text>`;
    svg.innerHTML = out;
  }

  function renderPartHitChart(hits) {
    const svg = $('partHitChart');
    const W = 640, H = 220, padL = 44, padR = 16, padT = 20, padB = 34;
    const cw = W - padL - padR, ch = H - padT - padB;
    const maxVal = Math.max(5, ...hits);
    const slot = cw / Math.max(1, hits.length);
    const total = hits.reduce((a, b) => a + b, 0) || 1;
    let out = '';
    hits.forEach((v, i) => {
      const bh = (v / maxVal) * ch;
      const bw = Math.min(90, slot * 0.56);
      const x = padL + i * slot + (slot - bw) / 2;
      const y = padT + ch - bh;
      const pct = Math.round((v * 100) / total);
      out += `<rect x="${x}" y="${y}" width="${bw}" height="${bh}" fill="url(#pg)" rx="5" />`;
      out += `<text x="${x + bw / 2}" y="${y - 6}" text-anchor="middle" font-size="11" fill="#e2e8f0" font-family="monospace">${v} (${pct}%)</text>`;
      out += `<text x="${x + bw / 2}" y="${H - 12}" text-anchor="middle" font-size="11" fill="#8ca0bf" font-family="monospace">P${i}</text>`;
    });
    svg.innerHTML = `<defs><linearGradient id="pg" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stop-color="#22d3ee"/><stop offset="100%" stop-color="#3b82f6"/></linearGradient></defs>` + out;
  }

  function renderBenchCharts(history) {
    const items = [...history].reverse();
    const drawBars = (id, getter, color, fmt) => {
      const svg = $(id);
      if (!items.length) {
        svg.innerHTML = `<text x="300" y="105" text-anchor="middle" fill="#8ca0bf" font-size="12">Run a benchmark above to plot comparison charts.</text>`;
        return;
      }
      const W = 600, H = 200, padL = 46, padR = 14, padT = 22, padB = 34;
      const cw = W - padL - padR, ch = H - padT - padB;
      const maxVal = Math.max(1, ...items.flatMap((it) => Array.isArray(getter(it)) ? getter(it) : [getter(it)]));
      const slot = cw / items.length;
      let out = '';
      items.forEach((it, i) => {
        const vals = getter(it);
        if (Array.isArray(vals)) {
          const bw = Math.min(28, slot * 0.34);
          const cx = padL + i * slot + slot / 2;
          vals.forEach((v, j) => {
            const h = (v / maxVal) * ch;
            const x = cx + (j === 0 ? -bw - 2 : 2);
            const y = padT + ch - h;
            out += `<rect x="${x}" y="${y}" width="${bw}" height="${h}" fill="${color[j]}" rx="3"/>`;
            out += `<text x="${x + bw / 2}" y="${y - 4}" text-anchor="middle" font-size="9.5" fill="#cbd5e1" font-family="monospace">${fmt(v)}</text>`;
          });
        } else {
          const bw = Math.min(60, slot * 0.55);
          const x = padL + i * slot + (slot - bw) / 2;
          const h = (vals / maxVal) * ch;
          const y = padT + ch - h;
          out += `<rect x="${x}" y="${y}" width="${bw}" height="${h}" fill="${color}" rx="4"/>`;
          out += `<text x="${x + bw / 2}" y="${y - 5}" text-anchor="middle" font-size="10.5" fill="#e2e8f0" font-family="monospace">${fmt(vals)}</text>`;
        }
        out += `<text x="${padL + i * slot + slot / 2}" y="${H - 12}" text-anchor="middle" font-size="10" fill="#8ca0bf">${esc(it.label.slice(0, 12))}</text>`;
      });
      svg.innerHTML = out;
    };
    drawBars('benchTpsChart', (r) => r.tps, '#10b981', (v) => Math.round(v));
    drawBars('benchLatChart', (r) => [r.spAvgUs / 1000, r.mpAvgUs / 1000], ['#22d3ee', '#a78bfa'], (v) => v.toFixed(1));
  }

  async function loadSubscriber(id) {
    const data = await api('/api/subscriber?id=' + id);
    if (!data || !data.profile) return;
    const p = data.profile;
    $('subProfileBox').innerHTML = [
      ['Subscriber', `SUB-${p.subscriber_id}`],
      ['Name', p.full_name],
      ['Plan', p.plan_id],
      ['Wallet', fmtUsd(p.wallet_micros)],
      ['Data Quota', `${Math.round((p.data_quota_kb || 0) / 1024)} MB`],
      ['Voice Quota', `${p.voice_quota_sec || 0} sec`],
      ['Status', p.status],
      ['Partition', `P${data.partitionHint}`],
    ].map(([k, v]) => `<div class="prof-tile"><span>${esc(k)}</span><strong>${esc(v)}</strong></div>`).join('');

    const wins = data.windowEvents || [];
    $('winCountBadge').textContent = `${wins.length} rows`;
    $('ttlWindowList').innerHTML = wins.length
      ? wins.map((w) => {
          const rem = Number(w.ttl_remaining_sec ?? 0);
          const pct = Math.min(100, Math.max(0, (rem / 60) * 100));
          return `<div class="ttl-row">
            <div class="ttl-row-top"><span>${esc(w.event_id)} · ${esc(w.tower_id)} (${esc(w.country_code)})</span><span class="amber">${rem}s left</span></div>
            <div class="ttl-bar"><div style="width:${pct}%"></div></div>
          </div>`;
        }).join('')
      : `<div class="muted small">Window empty — expired rows have been automatically evicted by VoltDB TTL.</div>`;

    $('subSessionsBody').innerHTML = (data.sessions || []).map((s) => `
      <tr>
        <td class="mono">${esc(s.session_id.slice(-10))}</td>
        <td>${esc(s.service_type)}</td>
        <td class="mono">${esc(s.tower_id)}</td>
        <td class="mono">${esc(s.reserved_units)}</td>
        <td class="mono">${esc(s.qos_class)}</td>
        <td>${esc(s.state)}</td>
        <td>${s.state === 'ACTIVE' ? `<button class="btn btn-sm btn-ghost" data-commit="${esc(s.session_id)}" data-units="${Math.max(1, Math.floor((s.reserved_units || 0) / 2))}">CCR-T</button>` : '—'}</td>
      </tr>`).join('') || `<tr><td colspan="7" class="muted">No active sessions</td></tr>`;

    $('subSessionsBody').querySelectorAll('button[data-commit]').forEach((b) => {
      b.addEventListener('click', async () => {
        const cr = await api('/api/commit', 'POST', {
          subscriberId: selectedSubId,
          sessionId: b.dataset.commit,
          actualUnits: Number(b.dataset.units),
        });
        $('manualResult').textContent = `Reconciled CCR-T · refunded ${fmtUsd(cr.refundMicros)} (${cr.refundUnits} units)`;
        loadSubscriber(selectedSubId);
      });
    });

    $('subCdrsBody').innerHTML = (data.cdrs || []).map((c) => `
      <tr>
        <td class="mono">${esc(c.event_id)}</td><td>${esc(c.event_type)}</td><td>${esc(c.service_type)}</td>
        <td class="mono">${esc(c.tower_id)}</td><td class="mono">${esc(c.requested_units)}</td><td class="mono">${esc(c.granted_units)}</td>
        <td class="mono">${fmtUsd(c.charge_micros)}</td>
        <td><span class="dec-tag dec-${esc(c.decision)}">${esc(c.decision)}</span></td>
        <td class="mono small muted">${esc(c.policy_reason)}</td>
      </tr>`).join('') || `<tr><td colspan="9" class="muted">No CDRs yet</td></tr>`;
  }

  function renderUI(d) {
    state = d;
    const c = d.cluster || {};
    const t = d.telemetry || {};
    const sim = d.simulator || {};
    const net = d.network || {};
    const st = d.streams || {};

    // Header badges
    const eb = $('engineBadge');
    if (c.mode === 'VOLTDB_LIVE') {
      eb.className = 'badge badge-live';
      eb.textContent = `VOLTDB_LIVE · ${c.version || '15.2.0'}`;
    } else {
      eb.className = 'badge badge-demo';
      eb.textContent = 'DEMO_MODE (In-Memory Preview)';
    }
    $('clusterBadge').textContent = `${c.hostCount || 1} node(s) · ${c.partitionCount || 4} partitions · k=${c.kfactor || 0}`;
    $('kSafetyBadge').textContent = `kfactor=${c.kfactor || 0}`;

    // Simulator bar
    const toggleBtn = $('simToggleBtn');
    if (sim.running) {
      toggleBtn.textContent = '⏸ Pause Live Traffic';
      toggleBtn.className = 'btn btn-danger';
      $('simLiveDot').className = 'dot live';
    } else {
      toggleBtn.textContent = '▶ Start Live Traffic';
      toggleBtn.className = 'btn btn-primary';
      $('simLiveDot').className = 'dot';
    }
    $('simMessage').textContent = sim.message || 'Idle';
    if (!mixInitialized) {
      $('tpsSlider').value = sim.targetTps || 20;
      $('tpsVal').textContent = sim.targetTps || 20;
      $('mixRoam').value = sim.roamPct ?? 15; $('mixRoamVal').textContent = (sim.roamPct ?? 15) + '%';
      $('mixTransfer').value = sim.transferPct ?? 8; $('mixTransferVal').textContent = (sim.transferPct ?? 8) + '%';
      $('mixVoice').value = sim.voicePct ?? 25; $('mixVoiceVal').textContent = (sim.voicePct ?? 25) + '%';
      mixInitialized = true;
    }

    document.querySelectorAll('.pill[data-scenario]').forEach((b) => {
      b.classList.toggle('active-pill', sim.activeScenario === b.dataset.scenario);
    });
    if (sim.activeScenario) {
      $('stopScenarioBtn').classList.remove('hidden');
      $('scenarioProgressWrap').classList.remove('hidden');
      $('scenarioProgressLabel').textContent = `Active Scenario: ${sim.activeScenario}`;
      $('scenarioRemaining').textContent = `${sim.scenarioRemainingSec || 0}s left`;
      $('scenarioProgressBar').style.width = `${sim.scenarioProgressPct || 0}%`;
    } else {
      $('stopScenarioBtn').classList.add('hidden');
      $('scenarioProgressWrap').classList.add('hidden');
    }

    // KPIs
    const sp = t.singlePartPercentiles || {};
    const mp = t.multiPartPercentiles || {};
    $('kpiLiveTps').innerHTML = `${t.liveTps || 0} <span class="unit">TPS</span>`;
    $('kpiSimTotal').textContent = `${(sim.totalSimEvents || 0).toLocaleString()} sim events · ${sim.inFlight || 0} in-flight`;
    $('kpiSpLatency').innerHTML = `${sp.avg ? fmtMs(sp.avg) : '—'} <span class="unit">ms</span>`;
    $('kpiSpSub').textContent = `p50 ${sp.p50 ? fmtMs(sp.p50) : '—'} · p99 ${sp.p99 ? fmtMs(sp.p99) : '—'}`;
    $('kpiMpLatency').innerHTML = `${mp.avg ? fmtMs(mp.avg) : '—'} <span class="unit">ms</span>`;
    $('kpiMpSub').textContent = `p50 ${mp.p50 ? fmtMs(mp.p50) : '—'} · p99 ${mp.p99 ? fmtMs(mp.p99) : '—'}`;
    $('kpiWindowRows').textContent = (net.windowRows || 0).toLocaleString();

    const decStats = net.decisionStats || [];
    const totalRev = decStats.reduce((a, r) => a + (Number(r.total_charge_micros) || 0), 0);
    const totalGranted = decStats.filter((r) => String(r.decision).startsWith('GRANTED') || r.decision === 'ROAMING_SURCHARGE')
      .reduce((a, r) => a + (Number(r.event_count) || 0), 0);
    const totalBlocked = decStats.filter((r) => r.decision === 'BLOCKED_POLICY' || r.decision === 'REJECTED_QUOTA')
      .reduce((a, r) => a + (Number(r.event_count) || 0), 0);
    $('kpiRevenue').textContent = fmtUsd(totalRev);
    $('kpiDecisions').textContent = `${totalGranted} granted · ${totalBlocked} blocked/rej`;
    $('kpiAlerts').textContent = st.totalExported || 0;
    $('kpiStreamStatus').textContent = st.kafkaActive ? 'Kafka LIVE + HMAC webhooks' : 'HMAC webhook sink active';

    // Charts
    renderTpsChart(t.series || []);
    renderLatChart(t.series || []);
    renderPartHitChart(t.partitionHits || [0, 0, 0, 0]);
    renderBenchCharts(d.benchmarks || []);

    // Tower grid
    const towerLoadMap = {};
    (net.towerLoad || []).forEach((r) => { towerLoadMap[r.tower_id] = Number(r.event_count) || 0; });
    const towers = net.towers || [];
    const maxTower = Math.max(1, ...towers.map((tw) => towerLoadMap[tw.towerId] || 0));
    $('towerGrid').innerHTML = towers.map((tw) => {
      const cnt = towerLoadMap[tw.towerId] || 0;
      const pct = Math.round((cnt * 100) / maxTower);
      return `<div class="tower-tile ${tw.isRoaming ? 'roaming' : ''}">
        <div class="tid">${esc(tw.towerId)} ${tw.isRoaming ? '✈' : ''}</div>
        <div class="muted small">${esc(tw.region)} (${esc(tw.countryCode)})</div>
        <div class="tcnt">${cnt}</div>
        <div class="tower-bar"><div style="width:${pct}%"></div></div>
      </div>`;
    }).join('');

    // MV summary
    const alertsSum = (net.alertSummary || []).slice(0, 6);
    $('mvSummaryBox').innerHTML =
      decStats.slice(0, 6).map((r) => `<div class="mv-row"><span class="dec-tag dec-${esc(r.decision)}">${esc(r.decision)}</span><span class="mono">${esc(r.event_count)}</span></div>`).join('') +
      alertsSum.map((a) => `<div class="mv-row"><span class="small">${esc(a.alert_type)}</span><span class="mono rose">${esc(a.alert_count)}</span></div>`).join('') ||
      '<div class="muted small">Start live traffic to populate materialized views.</div>';

    // CDR table
    $('cdrTableBody').innerHTML = ((d.recent && d.recent.cdrs) || []).map((r) => `
      <tr>
        <td class="mono">${esc(r.event_id)}</td>
        <td class="mono">${esc(r.subscriber_id)}</td>
        <td>${esc(r.event_type)}</td>
        <td>${esc(r.service_type)}</td>
        <td class="mono">${esc(r.tower_id)}</td>
        <td class="mono">${esc(r.granted_units)}/${esc(r.requested_units)}</td>
        <td class="mono">${fmtUsd(r.charge_micros)}</td>
        <td class="mono">${fmtUsd(r.balance_after_micros)}</td>
        <td><span class="dec-tag dec-${esc(r.decision)}">${esc(r.decision)}</span></td>
        <td class="mono small muted">${esc(r.policy_reason)}</td>
      </tr>`).join('') || `<tr><td colspan="10" class="muted">No events yet — click Start Live Traffic.</td></tr>`;

    // Scenarios cards (render once)
    if (!scenariosRendered && (sim.scenarios || []).length) {
      $('scenarioCards').innerHTML = sim.scenarios.map((s) => `
        <div class="scenario-card">
          <div>
            <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:5px;">
              <h4>${esc(s.name)}</h4>
              <span class="badge badge-muted">${esc(s.badge)}</span>
            </div>
            <p class="muted small">${esc(s.summary)}</p>
            <p class="sc-meta" style="margin-top:6px;">Feature: ${esc(s.voltdbFeature)}</p>
            <p class="sc-diff" style="margin-top:6px;">${esc(s.differentiator)}</p>
          </div>
          <button class="btn btn-primary btn-sm" data-launch="${esc(s.id)}">▶ Launch (${s.defaultDurationSec}s @ ~${s.targetTps} TPS)</button>
        </div>`).join('');
      $('scenarioCards').querySelectorAll('button[data-launch]').forEach((b) => {
        b.addEventListener('click', async () => {
          await api('/api/simulator/scenario', 'POST', { scenarioId: b.dataset.launch });
          document.querySelector('.tab[data-tab="telemetry"]').click();
          refreshDashboard();
        });
      });
      scenariosRendered = true;
    }

    // Benchmarks table
    $('benchTableBody').innerHTML = (d.benchmarks || []).map((b) => `
      <tr>
        <td>${esc(b.label)}</td><td class="mono">${b.totalRequests}</td><td class="mono">${b.concurrency}</td>
        <td class="mono">${b.multiPartPct}%</td><td class="mono">${b.hotKeyPct}%</td>
        <td class="mono green">${b.tps}</td>
        <td class="mono">${fmtMs(b.p50Us)}ms</td><td class="mono">${fmtMs(b.p95Us)}ms</td><td class="mono">${fmtMs(b.p99Us)}ms</td>
        <td class="mono cyan">${fmtMs(b.spAvgUs)}ms</td><td class="mono purple">${fmtMs(b.mpAvgUs)}ms</td>
        <td class="mono small">[${(b.partitionDistribution || []).join(', ')}]</td>
      </tr>`).join('') || `<tr><td colspan="12" class="muted">No benchmarks yet.</td></tr>`;

    // Cluster nodes & stats
    $('clusterNodesBox').innerHTML = (c.nodes || []).map((n) => `
      <div class="node-card">
        <div class="mono" style="font-weight:700">${esc(n.host || n.ip || 'node')}</div>
        <div class="small green">● ${esc(n.status || 'LIVE')} · ${esc(n.role || 'ACTIVE')}</div>
      </div>`).join('');
    $('partStatsBody').innerHTML = (c.partitionStats || []).map((ps) => `
      <tr><td class="mono">${esc(ps.table)}</td><td class="mono">P${esc(ps.partition)}</td><td class="mono">${esc(ps.tuple_count)}</td><td class="mono">${esc(ps.memory_kb)}</td></tr>`).join('');

    // Subscriber dropdown init once
    const subs = (d.recent && d.recent.subscribers) || [];
    if (!subscribersInitialized && subs.length) {
      $('subSelect').innerHTML = subs.map((s) => `<option value="${s.subscriber_id}">SUB-${s.subscriber_id} · ${esc(s.full_name)} (${esc(s.plan_id)})</option>`).join('');
      subscribersInitialized = true;
    }

    // Policy rules (skip re-render while user is editing a threshold or nothing changed)
    const rules = net.rules || [];
    const rulesSig = JSON.stringify(rules.map((r) => [
      r.ruleId || r.rule_id,
      r.enabled === true || r.enabled === 1,
      r.thresholdValue ?? r.threshold_value,
    ]));
    const editingRuleInput = document.activeElement && document.activeElement.classList && document.activeElement.classList.contains('rule-th-input');
    const grid = $('policyRulesGrid');
    const hasDirty = !!grid.querySelector('.rule-th-input[data-dirty="1"]');
    if (!editingRuleInput && !hasDirty && grid.dataset.sig !== rulesSig) {
      grid.dataset.sig = rulesSig;
      grid.innerHTML = rules.map((r) => {
        const enabled = r.enabled === true || r.enabled === 1;
        const rid = r.ruleId || r.rule_id;
        const rname = r.ruleName || r.rule_name;
        const th = r.thresholdValue ?? r.threshold_value;
        const act = r.action;
        const cond = r.conditionType || r.condition_type;
        const unitHint = cond === 'LOW_BALANCE' ? 'micros ($1=1M)' : cond === 'BURST_EVENTS' ? 'events/60s' : 'flag';
        return `<div class="rule-card" data-rule-card="${esc(rid)}">
          <div class="rule-head">
            <div><div class="mono small cyan">${esc(rid)}</div><strong>${esc(rname)}</strong></div>
            <label class="switch"><input type="checkbox" data-rule="${esc(rid)}" ${enabled ? 'checked' : ''}/><span class="slider"></span></label>
          </div>
          <div class="muted small">${esc(r.description)}</div>
          <div class="rule-th-row">
            <span class="mono small">action: <span class="amber">${esc(act)}</span></span>
            <div class="rule-th-controls">
              <input type="number" min="0" step="1" class="rule-th-input" data-th-input="${esc(rid)}" value="${esc(th)}" title="${esc(unitHint)}" />
              <button type="button" class="btn btn-sm btn-ghost rule-th-save" data-save-rule="${esc(rid)}">Save</button>
            </div>
          </div>
          <div class="mono small muted rule-th-hint">unit: ${esc(unitHint)}</div>
        </div>`;
      }).join('');

      const saveRule = async (rid, enabledOverride = null, btnEl = null) => {
        const card = grid.querySelector(`[data-rule-card="${rid}"]`);
        const cb = card.querySelector(`input[data-rule="${rid}"]`);
        const inp = card.querySelector(`input[data-th-input="${rid}"]`);
        const parsed = Number(inp.value);
        if (!Number.isFinite(parsed) || parsed < 0) {
          inp.focus();
          return;
        }
        const enabled = enabledOverride !== null ? enabledOverride : cb.checked;
        await api('/api/policy/toggle', 'POST', {
          ruleId: rid, enabled, thresholdValue: Math.round(parsed),
        });
        inp.dataset.dirty = '0';
        grid.dataset.sig = '';
        if (btnEl) {
          btnEl.textContent = 'Saved ✓';
          setTimeout(() => { if (btnEl.isConnected) btnEl.textContent = 'Save'; }, 1000);
        }
        refreshDashboard();
      };

      grid.querySelectorAll('input[data-rule]').forEach((cb) => {
        cb.addEventListener('change', () => saveRule(cb.dataset.rule, cb.checked));
      });
      grid.querySelectorAll('.rule-th-input').forEach((inp) => {
        inp.addEventListener('input', () => { inp.dataset.dirty = '1'; });
        inp.addEventListener('keydown', (e) => {
          if (e.key === 'Enter') {
            const rid = inp.dataset.thInput;
            const btn = grid.querySelector(`button[data-save-rule="${rid}"]`);
            saveRule(rid, null, btn);
          }
        });
      });
      grid.querySelectorAll('button[data-save-rule]').forEach((btn) => {
        btn.addEventListener('click', () => saveRule(btn.dataset.saveRule, null, btn));
      });
    }

    // Streams / Kafka / Webhooks
    $('stExported').textContent = st.totalExported || 0;
    $('stKafkaStatus').textContent = st.kafkaActive ? 'LIVE' : 'STANDBY';
    $('stKafkaStatus').className = 'kpi-val mono ' + (st.kafkaActive ? 'green' : 'muted');
    $('stKafkaTopic').textContent = `${st.kafkaTopic || 'volttel.policy.events'} @ ${st.kafkaBootstrap || 'localhost:9092'}`;
    $('stKafkaCounts').textContent = `${st.totalKafkaProduced || 0} / ${st.totalKafkaConsumed || 0}`;
    $('stWebhookCounts').textContent = `${st.totalWebhooksSent || 0} / ${st.totalWebhooksOk || 0}`;
    $('streamEventsBody').innerHTML = (st.events || []).slice(0, 25).map((e) => `
      <tr>
        <td class="mono">${esc(e.alertId)}</td><td class="mono">${esc(e.subscriberId)}</td>
        <td>${esc(e.alertType)}</td><td class="${e.severity === 'CRITICAL' ? 'rose' : 'amber'}">${esc(e.severity)}</td>
        <td>${esc(e.action)}</td><td class="mono">${esc(e.towerId)}</td>
        <td class="mono small">${esc(e.source)}</td><td class="small muted">${esc(e.details)}</td>
      </tr>`).join('') || `<tr><td colspan="8" class="muted">No policy events exported yet.</td></tr>`;

    $('webhookLogBox').innerHTML = (st.webhookLog || []).map((w) => `
      <div class="log-item"><span class="${w.verified ? 'green' : 'rose'}">${w.verified ? 'HMAC OK' : 'HMAC FAIL'}</span> · ${esc(w.ts)}<br/>${esc(w.payload)}</div>`).join('')
      || `<div class="muted small">Awaiting webhook deliveries...</div>`;

    $('kafkaLogBox').innerHTML = (st.kafkaLog || []).map((k) => `
      <div class="log-item"><span class="cyan">P${esc(k.partition)}@${esc(k.offset)}</span> key=${esc(k.key)}<br/>${esc(k.payload)}</div>`).join('')
      || `<div class="muted small">Kafka broker not running — start <code>docker compose -f docker-compose.kafka.yml up -d</code> to stream live.</div>`;
  }

  async function refreshDashboard() {
    try {
      const data = await api('/api/dashboard');
      renderUI(data);
    } catch (e) {
      $('engineBadge').textContent = 'BACKEND OFFLINE';
      $('engineBadge').className = 'badge badge-rose';
    }
  }

  refreshDashboard();
  setInterval(refreshDashboard, 1000);
})();
