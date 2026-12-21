'use strict';

const $ = id => document.getElementById(id);
const API = '/api/dashboard';
const EUROPE_VIEW = [[34, -32], [82, 40]];
const number = n => n == null || !Number.isFinite(Number(n)) ? '—' : Number(n).toLocaleString('en-GB');
const state = {
    panel: 'overview', page: 0, filter: 'all', search: '',
    selected: new Set(), labels: new Map(), country: '', countryPending: false,
    adminPath: [], adminOptionsLoading: false, adminRootLoaded: false,
    mode: 'aoi', availability: null, jobs: new Map(), submitting: new Set(),
    countrySeq: 0, mapSeq: 0, inventorySeq: 0, overviewSeq: 0,
    countryLoading: false, countriesLoaded: false, overview: null
};
let map, countryLayer, administrativeLayer, cellsLayer, cellTimer, pollTimer;
let lastOverview = 0, lastMapRefresh = 0, polling = false, pollAgain = false, overviewRefreshing = false;
const actions = {
    'gisco': ['gisco-download', 'canDownloadGISCO', 'gisco'],
    'osm': ['osm-download', 'canDownloadOSM', 'osm'],
    'grid': ['grid-initialization', 'canInitializeGrid', 'grid'],
    'administrative': ['administrative-boundaries', 'canDownloadAdministrativeBoundaries', 'administrative'],
    'aoi/selected': ['aoi-selected', 'canDownloadAOIs', 'aoi', true],
    'aoi/all': ['aoi-all', 'canDownloadAOIs', 'aoi'],
    'soilgrids/selected': ['soilgrids-selected', 'canDownloadSoilGrids', 'soilgrids', true],
    'soilgrids/all': ['soilgrids-all', 'canDownloadSoilGrids', 'soilgrids']
};
const titles = {
    'gisco-download': 'Download GISCO', 'osm-download': 'Download OSM',
    'grid-initialization': 'Initialize European Grid',
    'administrative-boundaries': 'Download Administrative Boundaries',
    'aoi-selected': 'Download Selected AOIs', 'aoi-all': 'Download All AOIs',
    'soilgrids-selected': 'Download Selected SoilGrids', 'soilgrids-all': 'Download All SoilGrids'
};
const css = getComputedStyle(document.documentElement);
const color = (key, fallback) => css.getPropertyValue(key).trim() || fallback;
const colors = {
    missing: color('--not-downloaded', '#a5a9ae'), aoi: color('--prepared', '#399b72'),
    soil: color('--soilgrids', '#8b70bc'), both: color('--fully-downloaded', '#238e94'),
    selected: color('--selected', '#238cf5'), administrative: color('--warning', '#b98528')
};

async function api(path, options = {}) {
    const response = await fetch(API + path, {cache: 'no-store', ...options});
    let data;
    try { data = await response.json(); }
    catch (_) { throw new Error('HTTP ' + response.status + ' — invalid API response'); }
    if (!response.ok) throw new Error(data.message || 'HTTP ' + response.status);
    return data;
}
function text(id, value) { $(id).textContent = value; }
function notice(message, error = false) {
    const node = $('notice');
    node.hidden = !message;
    node.textContent = message || '';
    node.classList.toggle('error', error);
}
function connected(ok) {
    text('connection', ok ? 'Management API connected' : 'Management API unavailable');
    $('connection').className = 'connection ' + (ok ? 'ok' : 'error');
    text('api-status', ok ? 'Connected' : 'Unavailable');
}
function showPanel(name) {
    state.panel = name;
    document.querySelectorAll('.panel').forEach(p => p.hidden = p.id !== name);
    document.querySelectorAll('.nav').forEach(b => b.classList.toggle('active', b.dataset.panel === name));
    text('page-title', document.querySelector('[data-panel="' + name + '"]').textContent.trim());
    if (name === 'overview') refreshOverview();
    refreshMapPresentation();
    if (name === 'explorer') openMap();
    else { ++state.mapSeq; clearTimeout(cellTimer); }
    if (name === 'logs') {
        refreshDiagnosticLogs();
    } else {
        stopDiagnosticLogs();
    }
}

// Overview and inventory
function renderOverview(data) {
    state.overview = data;
    const fields = {
        'metric-total': 'total', 'metric-prepared': 'prepared', 'metric-unprepared': 'unprepared',
        'metric-soilgrids': 'soilgrids_downloaded', 'metric-soilgrids-missing': 'soilgrids_missing',
        'metric-fully-available': 'fully_available', 'all-aoi-available': 'prepared',
        'all-aoi-missing': 'unprepared', 'all-soilgrids-available': 'soilgrids_downloaded',
        'all-soilgrids-missing': 'soilgrids_missing'
    };
    Object.entries(fields).forEach(([id, key]) => text(id, number(data[key])));
    for (const [id, key] of [['aoi-coverage-progress', 'prepared'], ['soilgrids-coverage-progress', 'soilgrids_downloaded']]) {
        const meter = $(id);
        meter.max = Math.max(1, Number(data.total) || 0);
        meter.value = Number(data[key]) || 0;
    }
}
async function refreshOverview() {
    const seq = ++state.overviewSeq;
    try {
        const data = await api('/overview');
        if (seq !== state.overviewSeq) return;
        renderOverview(data); lastOverview = Date.now();
        if (state.panel === 'overview') await refreshInventory();
    } catch (e) { if (seq === state.overviewSeq) notice(e.message, true); }
}
function textCell(tr, value, cls) {
    const td = document.createElement('td'); td.textContent = value;
    if (cls) td.className = cls;
    tr.append(td); return td;
}
function tagCell(tr, available, soil = false) {
    const td = document.createElement('td'), span = document.createElement('span');
    span.className = 'tag ' + (available ? (soil ? 'soilgrids' : 'ok') : 'missing');
    span.textContent = available ? 'Downloaded' : 'Not downloaded';
    td.append(span); tr.append(td);
}
async function refreshInventory() {
    const seq = ++state.inventorySeq;
    const query = new URLSearchParams({filter: state.filter, search: state.search, page: String(state.page)});
    try {
        const rows = await api('/inventory?' + query);
        if (seq !== state.inventorySeq) return;
        const body = $('inventory-body'); body.replaceChildren();
        if (!rows.length) {
            const tr = document.createElement('tr');
            textCell(tr, 'No AOIs found for the current filter.').colSpan = 5; body.append(tr);
        }
        for (const row of rows.slice(0, 50)) {
            const tr = document.createElement('tr');
            textCell(tr, row.code);
            textCell(tr, Number(row.lat).toFixed(4) + ', ' + Number(row.lon).toFixed(4));
            tagCell(tr, row.prepared === true);
            tagCell(tr, row.soilgrids_downloaded === true, true);
            const td = document.createElement('td'), button = document.createElement('button');
            button.className = 'secondary table-map'; button.textContent = 'View';
            button.onclick = () => { showPanel('explorer'); if (map) map.setView([row.lat, row.lon], 11); };
            td.append(button); tr.append(td); body.append(tr);
        }
        text('page-label', 'Page ' + (state.page + 1));
        $('prev-page').disabled = state.page === 0; $('next-page').disabled = rows.length < 51;
    } catch (e) { if (seq === state.inventorySeq) notice(e.message, true); }
}

// Leaflet map — no external basemap
function executionMapActive() {
    return Boolean($('exec-map-host')?.contains($('map')));
}
function mapVisible() {
    return executionMapActive()
        ? state.panel === 'execution' || state.panel === 'explorer'
        : state.panel === 'explorer';
}
function refreshMapPresentation() {
    const execution = executionMapActive();
    const card = $('map')?.closest('.map-card');
    if (!card) return;
    const toolbar = card.querySelector('.map-display-toolbar');
    if (toolbar) toolbar.hidden = execution;
    const legend = $('map-legend');
    if (legend) legend.hidden = execution;
    if (cellsLayer) {
        cellsLayer.setStyle(cellStyle);
        cellsLayer.eachLayer(layer => {
            const p = layer.feature.properties;
            const tip = document.createElement('span');
            tip.textContent = cellTooltip(p);
            layer.setTooltipContent(tip);
        });
    }
}
function cellTooltip(p) {
    const base = p.code + ' · ' + Number(p.landPercentage).toFixed(1) + '% land';
    return executionMapActive() ? base : base +
        ' · AOI: ' + (p.prepared ? 'available' : 'missing') +
        ' · SoilGrids: ' + (p.soilgridsDownloaded ? 'available' : 'missing');
}

function countryStyle(feature) {
    const picked = state.country === feature.properties.code;
    return {color: picked ? '#527ba0' : '#8297a5', weight: picked ? 1.7 : 1,
        fillColor: '#e5e9ec', fillOpacity: 0.55, interactive: false};
}
function cellStyle(feature) {
    const p = feature.properties, picked = state.selected.has(Number(p.id));
    if (executionMapActive()) return {color: picked ? colors.selected : '#788b92',
        weight: picked ? 2 : 0.7, fillColor: picked ? colors.selected : '#c7ced3',
        fillOpacity: picked ? 0.85 : 0.55, opacity: 1};
    const aoi = p.prepared === true, soil = p.soilgridsDownloaded === true;
    let fill = colors.missing;
    if (state.mode === 'aoi' && aoi) fill = colors.aoi;
    if (state.mode === 'soilgrids' && soil) fill = colors.soil;
    if (state.mode === 'combined') fill = aoi && soil ? colors.both : aoi ? colors.aoi : soil ? colors.soil : colors.missing;
    return {color: picked ? colors.selected : '#788b92', weight: picked ? 2.5 : 0.7,
        fillColor: fill, fillOpacity: 0.72, opacity: 1};
}
function redrawSelection() {
    const count = state.selected.size;
    text('selection-count', number(count)); text('selection-area', number(count * 16) + ' km²');
    text('download-selected', 'Download Selected AOIs (' + number(count) + ')');
    text('download-selected-soilgrids', 'Download Selected SoilGrids (' + number(count) + ')');
    const boundary = state.adminPath.at(-1);
    text('selection-description', state.countryPending ? 'Selecting geographic AOIs…' :
        boundary ? boundary.name + ' · Automatic selection. Click a cell to start a new manual selection.' :
        state.country ? 'Country selection. Click a cell to start a new manual selection.' :
        'Click cells or select a country or administrative area.');
    if (countryLayer) countryLayer.setStyle(countryStyle);
    if (cellsLayer) cellsLayer.setStyle(cellStyle);
    const list = $('selection-list'); list.replaceChildren();
    let shown = 0;
    for (const id of state.selected) {
        if (shown++ === 15) break;
        const row = document.createElement('div'); row.textContent = state.labels.get(id) || 'AOI ID ' + id; list.append(row);
    }
    if (count > 15) { const row = document.createElement('div'); row.textContent = '… and ' + number(count - 15) + ' more'; list.append(row); }
    renderButtons();
}
function setAdministrativeStatus(message = '') {
    const node = $('administrative-selection-status');
    node.textContent = message;
    node.hidden = !message;
}
function resetAdministrativeSelection() {
    state.adminPath = [];
    state.adminOptionsLoading = false;
    state.adminRootLoaded = false;
    const host = $('administrative-dropdowns');
    host.replaceChildren(); host.hidden = true;
    setAdministrativeStatus();
    if (administrativeLayer) administrativeLayer.clearLayers();
}
function clearCountryRequest() {
    ++state.countrySeq;
    state.countryPending = false; state.country = ''; $('country').value = '';
    state.selected.clear(); state.labels.clear();
    resetAdministrativeSelection();
}
function toggleManualCell(id, code) {
    // Leave geographic selection exactly once; subsequent manual clicks toggle normally.
    if (state.country || state.countryPending) {
        clearCountryRequest();
        text('geography-status', 'Manual AOI selection.');
    }
    if (state.selected.has(id)) { state.selected.delete(id); state.labels.delete(id); }
    else { state.selected.add(id); state.labels.set(id, code); }
    redrawSelection();
}
function geographicSubmissionConflict(group) {
    return state.submitting.has('grid') && (group === 'gisco' || group === 'osm') ||
        group === 'grid' && (state.submitting.has('gisco') || state.submitting.has('osm')) ||
        group === 'gisco' && state.submitting.has('administrative') ||
        group === 'administrative' && state.submitting.has('gisco');
}
function setMode(mode) {
    state.mode = mode;
    document.querySelectorAll('[data-map-mode]').forEach(button => {
        const active = button.dataset.mapMode === mode;
        button.classList.toggle('active', active); button.setAttribute('aria-pressed', String(active));
    });
    document.querySelectorAll('[data-legend-mode]').forEach(item => {
        const modes = item.dataset.legendMode.split(' '); item.hidden = !modes.includes('always') && !modes.includes(mode);
    });
    if (cellsLayer) cellsLayer.setStyle(cellStyle);
}
function openMap() {
    if (!window.L) { text('map-status', 'Leaflet could not load. Check internet access to unpkg.com.'); return; }
    if (!map) {
        map = L.map('map', {preferCanvas: true, minZoom: 2, maxZoom: 16,
            maxBounds: [[25, -45], [85, 85]], maxBoundsViscosity: 1, attributionControl: false});
        map.fitBounds(EUROPE_VIEW, {padding: [10, 10]});
        countryLayer = L.geoJSON(null, {style: countryStyle, interactive: false}).addTo(map);
        // Keep the outline above the AOI canvas without intercepting cell clicks.
        const pane = map.createPane('administrative-outline');
        pane.style.zIndex = '450'; pane.style.pointerEvents = 'none';
        administrativeLayer = L.geoJSON(null, {pane: 'administrative-outline', interactive: false,
            style: {color: colors.administrative, weight: 2.5, dashArray: '6 4', fill: false, interactive: false}}).addTo(map);
        cellsLayer = L.geoJSON(null, {style: cellStyle, onEachFeature: (f, layer) => {
            const p = f.properties, id = Number(p.id);
            const tip = document.createElement('span');
            tip.textContent = cellTooltip(p);
            layer.bindTooltip(tip, {sticky: true});
            layer.on('click', () => {
                toggleManualCell(id, p.code);
            });
        }}).addTo(map);
        map.on('movestart', () => { ++state.mapSeq; clearTimeout(cellTimer); });
        map.on('moveend', () => scheduleCells());
    }
    requestAnimationFrame(() => {
        if (!mapVisible()) return;
        refreshMapPresentation();
        map.invalidateSize({pan: false});
        if (!state.countriesLoaded) loadCountries();
        scheduleCells();
    });
}
async function loadCountries() {
    if (!map || state.countryLoading || state.countriesLoaded || !state.availability?.giscoAvailable || state.availability.giscoRunning) return;
    state.countryLoading = true;
    try {
        const data = await api('/countries');
        if (!data.features?.length) { text('geography-status', 'No country boundaries available yet.'); return; }
        countryLayer.clearLayers(); countryLayer.addData(data); cellsLayer.bringToFront();
        const select = $('country'), previous = select.value;
        select.replaceChildren(new Option('All Europe — no automatic selection', ''));
        const features = [...data.features].sort((a, b) => a.properties.name.localeCompare(b.properties.name));
        for (const f of features) select.append(new Option(f.properties.name, f.properties.code));
        select.value = previous;
        state.countriesLoaded = true;
        text('geography-status', 'GISCO country outlines clipped to the configured European study area.');
    } catch (e) { text('geography-status', e.message); }
    finally { state.countryLoading = false; renderButtons(); }
}
function scheduleCells(delay = 180) {
    clearTimeout(cellTimer); cellTimer = setTimeout(loadCells, delay);
}
async function loadCells() {
    if (!map || !mapVisible()) return;
    const seq = ++state.mapSeq;
    if (!state.availability?.gridAvailable || state.availability.gridRunning) {
        cellsLayer.clearLayers(); text('map-status', 'Initialize the European grid to display AOIs.'); return;
    }
    if (map.getZoom() < 8) { cellsLayer.clearLayers(); text('map-status', 'Europe overview — zoom in to see individual AOIs.'); return; }
    const b = map.getBounds();
    const west = Math.max(-45, b.getWest()), east = Math.min(85, b.getEast());
    const south = Math.max(25, b.getSouth()), north = Math.min(85, b.getNorth());
    if (west >= east || south >= north || east - west > 25 || north - south > 15) {
        cellsLayer.clearLayers(); text('map-status', 'Zoom in further.'); return;
    }
    try {
        const data = await api('/cells?' + new URLSearchParams({west, east, south, north}));
        if (seq !== state.mapSeq || !mapVisible()) return;
        cellsLayer.clearLayers();
        if (data.limited) { text('map-status', 'Too many visible AOIs. Zoom in further.'); return; }
        cellsLayer.addData(data); cellsLayer.bringToFront();
        for (const f of data.features) if (state.selected.has(Number(f.properties.id))) state.labels.set(Number(f.properties.id), f.properties.code);
        text('map-status', number(data.features.length) + ' visible AOIs. Click any cell to toggle selection.');
        redrawSelection();
    } catch (e) { if (seq === state.mapSeq) text('map-status', 'Map update failed: ' + e.message); }
}
// Geographic hierarchy. The backend supplies parent/child relationships;
// Statistical NUTS levels do not have identical legal meanings in every country.
function fitCountry(code) {
    if (!map || !countryLayer) return;
    countryLayer.eachLayer(layer => {
        if (layer.feature?.properties?.code === code) {
            const bounds = layer.getBounds();
            if (bounds.isValid()) map.fitBounds(bounds, {padding: [20, 20], maxZoom: 12});
        }
    });
}
function applyGeographicIds(ids) {
    state.selected = new Set(ids.map(Number)); state.labels.clear();
    if (cellsLayer) cellsLayer.eachLayer(layer => {
        const p = layer.feature.properties;
        if (state.selected.has(Number(p.id))) state.labels.set(Number(p.id), p.code);
    });
}
function administrativeTypeLabel(option) {
    const type = option.administrativeType;
    if (type === 'NUTS 2' && option.countryCode === 'EL') return 'Region (NUTS 2)';
    if (/^NUTS [123]$/.test(type || '')) return 'Statistical region (' + type + ')';
    return type || 'Subdivision';
}
function administrativeLabel(options) {
    const types = [...new Set(options.map(administrativeTypeLabel))];
    return types.length === 1 ? types[0] : 'Subdivision';
}
function appendAdministrativeDropdown(options, depth) {
    if (!options.length) return;
    const host = $('administrative-dropdowns');
    const label = document.createElement('label'), select = document.createElement('select');
    const type = administrativeLabel(options);
    label.append(document.createTextNode(type));
    select.dataset.adminDepth = String(depth);
    select.setAttribute('aria-label', type + ' — administrative level ' + (depth + 1));
    select.append(new Option('All — keep parent selection', ''));
    const byId = new Map();
    for (const option of options) {
        const id = String(option.id);
        byId.set(id, option);
        const name = option.name || option.nameEnglish || id;
        select.append(new Option(type === 'Subdivision' && option.administrativeType ?
            name + ' — ' + administrativeTypeLabel(option) : name, id));
    }
    select.addEventListener('change', () => selectAdministrative(depth, byId.get(select.value) || null));
    label.append(select); host.append(label); host.hidden = false;
    renderButtons();
}
async function loadAdministrativeChildren(seq, parentId, depth) {
    const current = () => seq === state.countrySeq;
    if (!current() || !state.country) return;
    if (!state.availability?.administrativeAvailable || state.availability.administrativeRunning) {
        setAdministrativeStatus(state.availability?.administrativeRunning ?
            'Administrative import running. Subdivisions will be available after import.' :
            state.availability?.administrativeUpdateRequired ?
                'Administrative data require a corrective import. Country selection is still available.' :
                'Download Administrative Boundaries to enable subdivisions.');
        return;
    }
    state.adminOptionsLoading = true;
    setAdministrativeStatus('Loading subdivisions…'); renderButtons();
    try {
        const query = parentId == null ? '' : '?' + new URLSearchParams({parentId: String(parentId)});
        const options = await api('/administrative/' + encodeURIComponent(state.country) + '/children' + query);
        if (!current()) return;
        if (!Array.isArray(options)) throw new Error('Invalid subdivision response.');
        if (parentId == null) state.adminRootLoaded = true;
        if (options.length) {
            appendAdministrativeDropdown(options, depth);
            setAdministrativeStatus('Available regional subdivisions (GISCO, ELSTAT, ONS). Statistical regions may differ from legal divisions.');
        } else {
            setAdministrativeStatus(parentId == null ? 'No imported subdivisions for this country. Coverage is incomplete or not verified.' :
                'End of available regional hierarchy.');
        }
    } catch (e) {
        if (current()) setAdministrativeStatus('Subdivision loading failed: ' + e.message);
    } finally {
        if (current()) { state.adminOptionsLoading = false; renderButtons(); }
    }
}
async function selectCountry() {
    const seq = ++state.countrySeq, code = $('country').value;
    resetAdministrativeSelection();
    state.country = code; state.selected.clear(); state.labels.clear();
    state.countryPending = Boolean(code); redrawSelection();
    if (!code) {
        text('geography-status', 'GISCO country outlines clipped to the configured European study area.');
        return;
    }
    fitCountry(code);
    try {
        const ids = await api('/countries/' + encodeURIComponent(code) + '/aois');
        if (seq !== state.countrySeq) return;
        applyGeographicIds(ids);
        text('geography-status', number(ids.length) + ' country AOIs selected.');
        await loadAdministrativeChildren(seq, null, 0);
    } catch (e) {
        if (seq === state.countrySeq) {
            state.selected.clear(); state.labels.clear();
            notice(e.message, true); text('geography-status', 'Country selection failed.');
        }
    } finally {
        if (seq === state.countrySeq) { state.countryPending = false; redrawSelection(); }
    }
}
async function selectAdministrative(depth, option) {
    if (!state.country || state.countryPending || state.adminOptionsLoading ||
        !state.availability?.administrativeAvailable || state.availability.administrativeRunning) return;
    const seq = ++state.countrySeq, code = state.country;
    const host = $('administrative-dropdowns');
    // Preserve ancestors and this dropdown. Remove stale descendants.
    while (host.children.length > depth + 1) host.lastElementChild.remove();
    state.adminPath = state.adminPath.slice(0, depth);
    if (option) state.adminPath.push(option);
    const chosen = state.adminPath.at(-1);
    state.countryPending = true; state.adminOptionsLoading = false;
    state.selected.clear(); state.labels.clear();
    if (administrativeLayer) administrativeLayer.clearLayers();
    redrawSelection();
    setAdministrativeStatus('Selecting geographic AOIs…');
    try {
        if (chosen) {
            const endpoint = '/administrative/' + encodeURIComponent(String(chosen.id));
            const [geometry, ids] = await Promise.all([api(endpoint + '/geometry'), api(endpoint + '/aois')]);
            if (seq !== state.countrySeq) return;
            if (administrativeLayer) {
                administrativeLayer.addData(geometry);
                const bounds = administrativeLayer.getBounds();
                if (map && bounds.isValid()) map.fitBounds(bounds, {padding: [20, 20], maxZoom: 14});
            }
            applyGeographicIds(ids);
            text('geography-status', chosen.name + ' · ' + number(ids.length) + ' AOIs selected.');
        } else {
            const ids = await api('/countries/' + encodeURIComponent(code) + '/aois');
            if (seq !== state.countrySeq) return;
            fitCountry(code); applyGeographicIds(ids);
            text('geography-status', number(ids.length) + ' country AOIs selected.');
        }
        if (option && !option.municipality) await loadAdministrativeChildren(seq, option.id, depth + 1);
        else if (option) setAdministrativeStatus('End of available regional hierarchy.');
        else setAdministrativeStatus('Parent area selected. Choose a subdivision to refine it.');
    } catch (e) {
        if (seq === state.countrySeq) {
            state.selected.clear(); state.labels.clear();
            if (administrativeLayer) administrativeLayer.clearLayers();
            setAdministrativeStatus('Selection failed: ' + e.message + ' — choose another option or clear selection.');
            text('geography-status', 'Administrative selection failed.'); notice(e.message, true);
        }
    } finally {
        if (seq === state.countrySeq) { state.countryPending = false; redrawSelection(); }
    }
}

// Availability and independent job buttons
function renderButtons() {
    const a = state.availability;
    document.querySelectorAll('[data-job]').forEach(button => {
        const config = actions[button.dataset.job];
        if (!config) return;
        const [, permission, group, selected] = config;
        const geographicConflict = geographicSubmissionConflict(group);
        button.disabled = !a?.[permission] || state.submitting.has(group) || geographicConflict ||
            Boolean(selected && (!state.selected.size || state.countryPending));
    });
    $('country').disabled = !a?.gridAvailable || a.gridRunning || !a.giscoAvailable || a.giscoRunning || !state.countriesLoaded;
    $('administrative-dropdowns').querySelectorAll('select').forEach(select => {
        select.disabled = !a?.gridAvailable || a.gridRunning || !a.administrativeAvailable ||
            a.administrativeRunning || state.countryPending || state.adminOptionsLoading || state.submitting.has('administrative');
    });
}
function availabilityBadge(id, available, running) {
    const node = $(id);
    node.className = 'availability-status ' + (running ? 'running' : available ? 'available' : 'missing');
    node.textContent = running ? 'Running' : available ? 'Available' : 'Not available';
}
function renderAvailability(a) {
    const old = state.availability; state.availability = a;
    availabilityBadge('gisco-availability', a.giscoAvailable, a.giscoRunning);
    availabilityBadge('osm-availability', a.osmAvailable, a.osmRunning);
    availabilityBadge('grid-availability', a.gridAvailable, a.gridRunning);
    availabilityBadge('administrative-availability', a.administrativeAvailable, a.administrativeRunning);
    if (!a.administrativeRunning) {
        if (a.administrativeAvailable) text('administrative-availability', 'Imported');
        else if (a.administrativeUpdateRequired) text('administrative-availability', 'Update required');
    }
    const availableCount = [a.giscoAvailable, a.osmAvailable, a.gridAvailable, a.administrativeAvailable].filter(Boolean).length;
    text('initialization-summary-status', availableCount + ' / 4 available' + (a.giscoRunning || a.osmRunning || a.gridRunning || a.administrativeRunning ? ' · Operations running' : ''));
    const adminDep = $('administrative-dependency-note');
    adminDep.className = 'dependency-note ' + (a.administrativeAvailable || a.canDownloadAdministrativeBoundaries ? 'ready' : 'blocked');
    adminDep.textContent = a.administrativeRunning ? 'Administrative download or import running.' :
        a.administrativeAvailable ? 'Regional import completed (GISCO, ELSTAT, ONS). Available coverage only; statistical regions may differ from legal divisions.' :
        a.administrativeUpdateRequired ? (a.canDownloadAdministrativeBoundaries ?
            'Corrective import required. Existing valid regional files will be reused.' :
            'Corrective import required. Waiting for GISCO country boundaries.') :
        a.canDownloadAdministrativeBoundaries ? 'GISCO countries available. Ready to acquire regional boundaries.' :
        'Requires completed GISCO country boundaries download.';
    const adminButton = $('download-administrative');
    adminButton.textContent = a.administrativeRunning ? 'Importing Administrative Boundaries…' :
        a.administrativeAvailable ? 'Administrative Boundaries Imported' :
        a.administrativeUpdateRequired ? 'Update Administrative Boundaries' : 'Download Administrative Boundaries';
    const dep = $('grid-dependency-note');
    dep.className = 'dependency-note ' + (a.gridAvailable || a.canInitializeGrid ? 'ready' : 'blocked');
    dep.textContent = a.gridRunning ? 'Grid initialization running.' : a.gridAvailable ? 'European grid already initialized.' : a.canInitializeGrid ? 'GISCO and OSM available. Ready to initialize.' : 'Requires completed GISCO and OSM downloads.';
    if (!a.giscoAvailable) {
        state.countriesLoaded = false;
        if (countryLayer) countryLayer.clearLayers();
        text('geography-status', 'Download GISCO in Geographic Initialization.');
    }
    if (old?.giscoRunning && !a.giscoRunning) state.countriesLoaded = false;
    if (state.country && old?.administrativeAvailable && !a.administrativeAvailable) {
        // Invalidate stale administrative selections, but keep the country selection usable.
        selectCountry();
    } else if (state.country && old?.administrativeRunning && !a.administrativeRunning) {
        // A reimport can change the hierarchy. Return to the country before using new child IDs.
        selectCountry();
    } else if (state.country && !state.countryPending && !state.adminOptionsLoading &&
        !state.adminRootLoaded && a.administrativeAvailable && !a.administrativeRunning &&
        (!old || !old.administrativeAvailable)) {
        loadAdministrativeChildren(state.countrySeq, null, 0);
    }
    if (mapVisible()) {
        if (!state.countriesLoaded) loadCountries();
        if (!old || old.gridAvailable !== a.gridAvailable || old.gridRunning !== a.gridRunning) scheduleCells();
    }
    renderButtons();
}

// Real progress, including unknown totals
function duration(seconds) {
    if (seconds == null || !Number.isFinite(Number(seconds)) || Number(seconds) < 0) return '—';
    let s = Math.floor(Number(seconds));
    const d = Math.floor(s / 86400); s %= 86400;
    const h = Math.floor(s / 3600); s %= 3600;
    const m = Math.floor(s / 60); s %= 60;
    return [d ? d + 'd' : '', h ? h + 'h' : '', m ? m + 'm' : '', s + 's'].filter(Boolean).join(' ');
}
function bytes(n) {
    const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB']; let i = 0;
    while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
    return n.toLocaleString('en-GB', {maximumFractionDigits: i ? 1 : 0}) + ' ' + units[i];
}
function amount(n, unit) { return n == null || n < 0 ? '—' : /^bytes?$/i.test(unit || '') ? bytes(Number(n)) : number(n); }
function speed(p) {
    const n = Number(p.unitsPerSecond);
    if (!(n > 0) || !p.unit) return '—';
    return /^bytes?$/i.test(p.unit) ? bytes(n) + '/s' : n.toLocaleString('en-GB', {maximumFractionDigits: 2}) + ' ' + p.unit + '/s';
}
function progressMeter(meter, p, status) {
    const known = p.percentage != null && Number.isFinite(Number(p.percentage));
    if (known) meter.value = Math.max(0, Math.min(100, Number(p.percentage)));
    else if (status === 'RUNNING') meter.removeAttribute('value');
    else { meter.removeAttribute('value'); meter.hidden = true; }
    if (known || status === 'RUNNING') meter.hidden = false;
    return known ? Number(p.percentage).toFixed(1) + '%' : status === 'RUNNING' ? 'In progress' : '—';
}
function countText(p) {
    const completed = p.completed ?? p.processed;
    const byteUnit = /^bytes?$/i.test(p.unit || '');
    const suffix = !byteUnit && p.unit ? ' ' + p.unit : '';
    if ((p.status === 'COMPLETED' || p.state === 'COMPLETED') && (p.total == null || p.total < 0)) return amount(completed, p.unit) + suffix;
    return amount(completed, p.unit) + ' / ' + amount(p.total, p.unit) + suffix;
}
function setField(root, selector, value) { root.querySelector(selector).textContent = value; }
function templateCard(host, template, className) {
    let card = host.querySelector('.' + className);
    if (!card) { host.replaceChildren($(template).content.cloneNode(true)); card = host.querySelector('.' + className); }
    return card;
}
function renderJobCard(host, job) {
    if (!job || job.state === 'IDLE') { host.replaceChildren(); return; }
    const card = templateCard(host, 'job-progress-template', 'job-progress-card');
    const status = job.state, cls = status.toLowerCase();
    card.className = 'job-progress-card ' + cls;
    setField(card, '.job-progress-stage', titles[job.key] || job.task);
    const badge = card.querySelector('.job-progress-state'); badge.className = 'job-progress-state ' + cls; badge.textContent = status;
    const datasetJob = ['gisco-download', 'osm-download'].includes(job.key);
    const stageFinished = datasetJob && status === 'RUNNING' && Number(job.percentage) === 100;
    const displayed = stageFinished ? {...job, percentage: null} : job;
    setField(card, '.job-progress-percentage', progressMeter(card.querySelector('progress'), displayed, status));
    setField(card, '.job-progress-count', countText(job));
    setField(card, '[data-progress-field="speed"]', speed(job));
    setField(card, '[data-progress-field="elapsed"]', duration(job.elapsedSeconds));
    setField(card, '[data-progress-field="eta"]', duration(stageFinished ? null : job.estimatedRemainingSeconds));
    const aggregate = /^(aoi|soilgrids)-(selected|all)$/.test(job.key);
    card.querySelector('.job-result-counters').hidden = !aggregate;
    if (aggregate) {
        for (const key of ['downloaded', 'skipped', 'failed', 'remaining']) {
            const match = String(job.message || '').match(new RegExp('(?:^|\\|\\s*)' + key + ':\\s*(\\d+)', 'i'));
            const remaining = key === 'remaining' && job.total >= 0 ? Math.max(0, job.total - job.completed) : null;
            setField(card, '[data-progress-field="' + key + '"]', number(match ? Number(match[1]) : remaining));
        }
    }
    setField(card, '.job-progress-message', job.message || '');
}
const reusableFileStages = new Set([
    'giscoDownload', 'giscoExtraction', 'osmDownload', 'osmExtraction',
    'nutsDownload', 'nutsExtraction', 'elstatDownload', 'elstatExtraction',
    'ukCountriesDownload', 'ukCountriesExtraction', 'ukCountiesDownload', 'ukCountiesExtraction'
]);
function displayedFileProgress(snapshot, stageKey) {
    if (!snapshot || snapshot.status !== 'SKIPPED' || !reusableFileStages.has(stageKey)) return snapshot;
    // GeographicFileService reports SKIPPED after successful cache validation.
    // Do not change the original snapshot or invent a new download rate.
    const message = stageKey.endsWith('Extraction') ? 'Existing validated files reused.' : 'Existing validated archive reused.';
    return {...snapshot, status: 'COMPLETED', percentage: 100, unitsPerSecond: null,
        estimatedRemainingSeconds: null, message: message + (snapshot.message ? ' ' + snapshot.message : '')};
}
function renderStage(host, snapshot, stageKey = host.dataset.stageProgress) {
    if (!snapshot) { host.replaceChildren(); return; }
    const displayed = displayedFileProgress(snapshot, stageKey);
    const card = templateCard(host, 'stage-progress-template', 'stage-progress-card');
    const status = displayed.status;
    card.className = 'stage-progress-card ' + status.toLowerCase();
    setField(card, '.stage-progress-name', displayed.stage || host.dataset.stageLabel);
    setField(card, '.stage-progress-percentage', progressMeter(card.querySelector('progress'), displayed, status));
    setField(card, '[data-stage-field="count"]', countText(displayed));
    setField(card, '[data-stage-field="speed"]', speed(displayed));
    setField(card, '[data-stage-field="elapsed"]', duration(displayed.elapsedSeconds));
    setField(card, '[data-stage-field="eta"]', duration(displayed.estimatedRemainingSeconds));
    setField(card, '.stage-progress-message', status + ' · ' + (displayed.message || ''));
}
function renderJobs(jobs, stages, snapshots) {
    const previous = state.jobs;
    // DashboardJobs exposes the exception message on failure. Preserve aggregate counters from ProgressService.
    const rawKeys = {'aoi-selected': 'aoi-download-selected', 'aoi-all': 'aoi-download-all', 'soilgrids-selected': 'soilgrids-selected', 'soilgrids-all': 'soilgrids-all'};
    const raw = new Map((Array.isArray(snapshots) ? snapshots : []).map(p => [p.key, p]));
    state.jobs = new Map(jobs.map(job => {
        const p = raw.get(rawKeys[job.key]);
        if (p && job.state === 'FAILED' && p.message && p.message !== job.message) return [job.key, {...job, message: job.message + ' | ' + p.message}];
        return [job.key, job];
    }));
    document.querySelectorAll('[data-progress-job]').forEach(host => renderJobCard(host, state.jobs.get(host.dataset.progressJob)));
    document.querySelectorAll('[data-stage-progress]').forEach(host => renderStage(host, stages?.[host.dataset.stageProgress]));
    const active = [...state.jobs.values()].filter(job => job.state === 'RUNNING');
    let changed = false;
    for (const job of state.jobs.values()) {
        const old = previous.get(job.key);
        if (old && old.state !== job.state && ['COMPLETED', 'FAILED'].includes(job.state)) {
            changed = true;
            if (job.state === 'FAILED') notice((titles[job.key] || job.task) + ': ' + job.message, true);
            if (job.key === 'gisco-download') state.countriesLoaded = false;
        }
    }
    return {active, changed};
}

// Poll without overlapping requests. Expensive totals are refreshed less frequently.
async function poll() {
    if (polling) { pollAgain = true; return; }
    polling = true; clearTimeout(pollTimer);
    try {
        const [availability, jobs, stages, snapshots] = await Promise.all([
            api('/availability'), api('/jobs/all-status'), api('/progress/geographic'), api('/progress')
        ]);
        renderAvailability(availability);
        const {active, changed} = renderJobs(jobs, stages, snapshots);
        connected(true);
        const now = Date.now();
        if (!overviewRefreshing && (changed || now - lastOverview >= (active.length ? 15000 : 60000))) {
            overviewRefreshing = true;
            refreshOverview().finally(() => { overviewRefreshing = false; });
        }
        if (mapVisible() && (changed || now - lastMapRefresh >= 10000)) {
            lastMapRefresh = now; scheduleCells();
        }
        if (mapVisible() && !state.countriesLoaded) loadCountries();
    } catch (error) {
        console.error('Dashboard polling failed:', error);
        connected(false); state.availability = null; renderButtons();
    } finally {
        polling = false;
        const delay = pollAgain ? 0 : 3000; pollAgain = false;
        pollTimer = setTimeout(poll, delay);
    }
}
async function startJob(path) {
    const config = actions[path]; if (!config) return;
    const [key, permission, group, selected] = config;
    if (!state.availability?.[permission] || state.submitting.has(group) || geographicSubmissionConflict(group) || (selected && (!state.selected.size || state.countryPending))) return;
    const ids = selected ? [...state.selected] : null;
    const prompts = {
        'grid': 'Initialize the full European grid using the available GISCO and OSM data?',
        'administrative': state.availability.administrativeUpdateRequired ?
            'Run the corrective regional import (GISCO, ELSTAT, ONS)? Existing valid files will be reused and stored boundaries updated.' :
            'Download and import regional boundaries (GISCO, ELSTAT, ONS)? Existing valid files will be reused.',
        'aoi/all': 'Export ALL registered European AOIs, regardless of map selection?',
        'soilgrids/all': 'Download SoilGrids for ALL registered European AOIs? This may require substantial time, disk space and many requests to ISRIC.',
        'aoi/selected': 'Export ' + number(ids?.length) + ' selected AOI GeoJSON files?',
        'soilgrids/selected': 'Download sand and clay for ' + number(ids?.length) + ' selected AOIs?'
    };
    if (prompts[path] && !window.confirm(prompts[path])) return;
    state.submitting.add(group); renderButtons();
    try {
        const options = {method: 'POST'};
        if (selected) { options.headers = {'Content-Type': 'application/json'}; options.body = JSON.stringify({ids}); }
        const accepted = await api('/jobs/' + path, options);
        notice('Job accepted: ' + (accepted.task || titles[key]));
        // Do not unlock the accepted job on stale availability from before POST.
        if (state.availability) state.availability[permission] = false;
        if (group === 'gisco' || group === 'osm') { if (state.availability) state.availability.canInitializeGrid = false; }
        if (group === 'gisco' && state.availability) state.availability.canDownloadAdministrativeBoundaries = false;
        if (group === 'administrative' && state.availability) {
            state.availability.canDownloadGISCO = false;
            state.availability.administrativeRunning = true;
        }
        if (group === 'grid' && state.availability) {
            for (const name of ['canDownloadGISCO', 'canDownloadOSM', 'canDownloadAOIs', 'canDownloadSoilGrids']) state.availability[name] = false;
        }
    } catch (e) { notice(e.message, true); }
    finally { state.submitting.delete(group); renderButtons(); poll(); }
}

// ============================================================================
// Diagnostic logs — independent of geographic and scientific job polling
// ============================================================================
const diagnosticLogs = {
    lines: [],
    source: null,
    limit: null,
    timer: null,
    request: null,
    generation: 0, clearing: false
};

function diagnosticLevel(line) {
    if (line.startsWith('{')) {
        try {
            const level = JSON.parse(line).level;
            if (typeof level === 'string') {
                return level.toUpperCase().replace(/^WARN$/, 'WARNING');
            }
        } catch (_) {
            // A partial or non-JSON line remains plain text.
        }
    }
    const match = line.match(/^\S+\s+(TRACE|DEBUG|INFO|WARN(?:ING)?|ERROR|FATAL)\b/i);
    return match ? match[1].toUpperCase().replace(/^WARN$/, 'WARNING') : '';
}

function renderDiagnosticLogs() {
    const output = $('logs-output');
    const level = $('logs-level').value;
    const search = $('logs-search').value.trim().toLowerCase();
    const fragment = document.createDocumentFragment();
    const previousScroll = output.scrollTop;
    let displayed = 0;
    let inheritedLevel = '';

    for (const line of diagnosticLogs.lines) {
        const detectedLevel = diagnosticLevel(line);
        if (detectedLevel) {
            inheritedLevel = detectedLevel;
        }
        const actualLevel = detectedLevel || inheritedLevel;
        if (level !== 'all' && actualLevel !== level) {
            continue;
        }
        if (search && !line.toLowerCase().includes(search)) {
            continue;
        }
        const row = document.createElement('span');
        row.className = 'log-line' + (actualLevel ? ' log-' + actualLevel.toLowerCase() : '');
        row.textContent = line;
        fragment.append(row, document.createTextNode('\n'));
        displayed++;
    }

    output.replaceChildren(fragment);
    if (!displayed) {
        output.textContent = diagnosticLogs.lines.length ? 'No matching log lines.' : 'No logs available.';
    }
    output.scrollTop = $('logs-scroll').checked ? output.scrollHeight : previousScroll;
    text('logs-count', displayed + ' / ' + diagnosticLogs.lines.length + ' loaded lines');
    $('logs-download').disabled = diagnosticLogs.lines.length === 0;
}

function stopDiagnosticLogs() {
    clearTimeout(diagnosticLogs.timer);
    diagnosticLogs.timer = null;
    diagnosticLogs.generation++;
    if (diagnosticLogs.request) {
        diagnosticLogs.request.abort();
        diagnosticLogs.request = null;
    }
}

function scheduleDiagnosticLogs() {
    clearTimeout(diagnosticLogs.timer);
    if (state.panel === 'logs' && $('logs-live').checked && !document.hidden) {
        diagnosticLogs.timer = setTimeout(refreshDiagnosticLogs, 2000);
    }
}

async function refreshDiagnosticLogs() {
    if (state.panel !== 'logs' || document.hidden || diagnosticLogs.request || diagnosticLogs.clearing) {
        return;
    }
    clearTimeout(diagnosticLogs.timer);
    const source = $('logs-source').value;
    const limit = $('logs-limit').value;
    const generation = ++diagnosticLogs.generation;
    const controller = new AbortController();
    diagnosticLogs.request = controller;
    const deadline = setTimeout(() => controller.abort(), 15000);
    try {
        const query = new URLSearchParams({source, lines: limit});
        const response = await fetch('/api/logs?' + query, {
            cache: 'no-store',
            signal: controller.signal,
            headers: {Accept: 'application/json'}
        });
        if (!response.ok) {
            throw new Error('HTTP ' + response.status);
        }
        const data = await response.json();
        if (!data || !Array.isArray(data.lines) || !data.lines.every(line => typeof line === 'string') ||
            typeof data.available !== 'boolean' || String(data.source).toLowerCase() !== source) {
            throw new Error('Invalid log API response');
        }
        if (generation !== diagnosticLogs.generation || state.panel !== 'logs') {
            return;
        }
        diagnosticLogs.lines = data.lines;
        diagnosticLogs.source = source;
        diagnosticLogs.limit = limit;
        renderDiagnosticLogs();
        const timestamp = new Date(data.readAt);
        const updated = Number.isFinite(timestamp.getTime()) ? timestamp.toLocaleTimeString('en-GB') : 'just now';
        text('logs-status', !data.available ? 'Log file not available yet.' :
            'Updated ' + updated + (data.truncated ? ' · Showing recent lines only.' : ''));
    } catch (error) {
        if (generation === diagnosticLogs.generation) {
            text('logs-status', 'Log refresh failed: ' + (error.name === 'AbortError' ? 'Request timed out' : error.message) +
                (diagnosticLogs.lines.length ? ' · Showing previously loaded lines.' : ''));
        }
    } finally {
        clearTimeout(deadline);
        if (generation === diagnosticLogs.generation) {
            diagnosticLogs.request = null;
            scheduleDiagnosticLogs();
        }
    }
}

function resetDiagnosticLogs() {
    stopDiagnosticLogs();
    diagnosticLogs.lines = [];
    diagnosticLogs.source = null;
    diagnosticLogs.limit = null;
    renderDiagnosticLogs();
    text('logs-status', 'Loading logs…');
    refreshDiagnosticLogs();
}

function downloadDiagnosticLogs() {
    if (!diagnosticLogs.lines.length || !diagnosticLogs.source) {
        return;
    }
    const blob = new Blob([diagnosticLogs.lines.join('\n') + '\n'], {type: 'text/plain;charset=utf-8'});
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = 'insar4sm-' + diagnosticLogs.source + '-' + new Date().toISOString().replace(/[:.]/g, '-') + '.log';
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
}

async function clearDiagnosticLogs() {
    if (diagnosticLogs.clearing || !confirm('Clear all Python and Java diagnostic logs, including rotated backups?')) return;
    diagnosticLogs.clearing = true;
    stopDiagnosticLogs();
    $('logs-clear').disabled = true;
    try {
        const response = await fetch('/api/logs/clear?confirmed=true', {method: 'POST', credentials: 'same-origin'});
        if (!response.ok) throw new Error('HTTP ' + response.status);
        diagnosticLogs.lines = [];
        renderDiagnosticLogs();
        notice('Diagnostic logs cleared. New entries may appear.');
    } catch (e) { notice('Log clearing failed: ' + e.message, true); }
    finally {
        diagnosticLogs.clearing = false;
        $('logs-clear').disabled = false;
        refreshDiagnosticLogs();
    }
}
function bindDiagnosticLogs() {
    if ($('logs-clear')) {
        $('logs-clear').disabled = false;
        $('logs-clear').addEventListener('click', clearDiagnosticLogs);
    }
    $('logs-refresh').addEventListener('click', () => {
        stopDiagnosticLogs();
        refreshDiagnosticLogs();
    });
    $('logs-source').addEventListener('change', resetDiagnosticLogs);
    $('logs-limit').addEventListener('change', resetDiagnosticLogs);
    $('logs-level').addEventListener('change', renderDiagnosticLogs);
    $('logs-search').addEventListener('input', renderDiagnosticLogs);
    $('logs-scroll').addEventListener('change', renderDiagnosticLogs);
    $('logs-live').addEventListener('change', () => {
        clearTimeout(diagnosticLogs.timer);
        if ($('logs-live').checked) {
            refreshDiagnosticLogs();
        }
    });
    $('logs-download').addEventListener('click', downloadDiagnosticLogs);
    document.addEventListener('visibilitychange', () => {
        if (document.hidden) {
            stopDiagnosticLogs();
        } else if (state.panel === 'logs' && $('logs-live').checked) {
            refreshDiagnosticLogs();
        }
    });
}

// Event bindings
document.querySelectorAll('.nav').forEach(b => b.onclick = () => showPanel(b.dataset.panel));
$('refresh-overview').onclick = refreshOverview;
$('inventory-apply').onclick = () => { state.page = 0; state.filter = $('inventory-filter').value; state.search = $('inventory-search').value.trim(); refreshInventory(); };
$('inventory-search').addEventListener('keydown', e => { if (e.key === 'Enter') $('inventory-apply').click(); });
$('prev-page').onclick = () => { if (state.page > 0) { state.page--; refreshInventory(); } };
$('next-page').onclick = () => { state.page++; refreshInventory(); };
$('country').onchange = selectCountry;
$('clear-selection').onclick = () => { clearCountryRequest(); text('geography-status', 'Selection cleared.'); redrawSelection(); };
$('reset-map').onclick = () => { if (map) { const bounds = countryLayer.getBounds(); map.fitBounds(bounds.isValid() ? bounds : EUROPE_VIEW, {padding: [15, 15]}); } };
document.querySelectorAll('[data-map-mode]').forEach(b => b.onclick = () => setMode(b.dataset.mapMode));
document.querySelectorAll('[data-job]').forEach(b => b.onclick = () => startJob(b.dataset.job));
$('geographic-initialization').addEventListener('toggle', () => {
    if (map && state.panel === 'explorer') requestAnimationFrame(() => map.invalidateSize({pan: false}));
});
bindDiagnosticLogs();
setMode('aoi');
redrawSelection();
poll();

// ============================================================================
// Individual scientific execution, daily results and management.
// The matching templates supply the controls; do not bind the old inline
// dashboard-scientific-scripts fragment alongside this implementation.
// ============================================================================
document.addEventListener('DOMContentLoaded', () => {
    'use strict';

    // Until the matching Individual templates are installed, the previous
    // template owns the legacy scientific handlers. Never bind both sets.
    if (!$('exec-aoi-add') || !$('mgmt-jobs')) return;

    const jobApi = '/api/execution/jobs';
    const authApi = '/api/execution/authentication/sessions';
    const resultApi = '/api/results';
    const managementApi = '/api/management/jobs';
    const terminal = new Set(['COMPLETED', 'PARTIALLY_COMPLETED', 'FAILED', 'CANCELLED', 'INSUFFICIENT_DATA']);
    const resumable = new Set(['PAUSED', 'INTERRUPTED', 'CREDENTIALS_REQUIRED']);
    const retryable = new Set(['FAILED', 'PARTIALLY_COMPLETED']);

    function put(id, value) {
        const node = $(id);
        if (node) node.textContent = value == null ? '—' : String(value);
    }
    function disable(id, disabled) { if ($(id)) $(id).disabled = Boolean(disabled); }
    function bind(id, event, handler) { $(id)?.addEventListener(event, handler); }
    function visible(id) { return Boolean($(id) && !$(id).hidden); }
    function fmt(value) {
        return value == null ? '—' : typeof value === 'number'
            ? value.toLocaleString('en-GB', {maximumFractionDigits: 8}) : String(value);
    }
    function dateTime(value) {
        return value ? new Date(value).toLocaleString('en-GB', {timeZone: 'Europe/Athens'}) : '—';
    }
    function dailyDate(value) {
        // A daily aggregate is keyed by a UTC acquisition calendar date,
        // not an instant in the browser's local time zone.
        if (typeof value !== 'string') return fmt(value);
        const match = /^(\d{4})-(\d{2})-(\d{2})$/.exec(value);
        return match ? match[3] + '/' + match[2] + '/' + match[1] : value;
    }
    function size(value) {
        return value == null || !Number.isFinite(Number(value)) || Number(value) < 0
            ? '—' : bytes(Number(value));
    }
    async function request(url, method = 'GET', body) {
        const options = {method, cache: 'no-store', credentials: 'same-origin'};
        if (body !== undefined) {
            options.headers = {'Content-Type': 'application/json'};
            options.body = JSON.stringify(body);
        }
        const response = await fetch(url, options);
        let data = null;
        const raw = await response.text();
        if (raw) {
            try { data = JSON.parse(raw); }
            catch (_) {
                const error = new Error('HTTP ' + response.status + ' — invalid API response.');
                error.status = response.status;
                throw error;
            }
        }
        if (!response.ok) {
            const error = new Error(data?.message || 'HTTP ' + response.status);
            error.status = response.status;
            throw error;
        }
        return data;
    }
    function row(host, values, action) {
        const tr = document.createElement('tr');
        for (const value of values) textCell(tr, fmt(value));
        if (action) {
            const td = document.createElement('td');
            const button = document.createElement('button');
            button.type = 'button';
            button.className = 'secondary';
            button.textContent = action.label;
            button.onclick = action.run;
            td.append(button);
            tr.append(td);
        }
        $(host)?.append(tr);
    }
    function meter(id, value) {
        const node = $(id);
        if (!node) return;
        if (value == null || !Number.isFinite(Number(value))) node.removeAttribute('value');
        else node.value = Math.max(0, Math.min(100, Number(value)));
    }
    function clear(id) { $(id)?.replaceChildren(); }

    // Shared map, exact AOI-code lookup, and selection within Individual.
    const mapCard = $('explorer')?.querySelector('.map-card');
    const mapAnchor = document.createComment('Shared map home');
    if (mapCard) mapCard.before(mapAnchor);

    function restoreMap() {
        const host = $('exec-map-host');
        if (mapCard && host?.contains(mapCard)) {
            mapAnchor.after(mapCard);
            host.hidden = true;
            $('exec-map-open')?.setAttribute('aria-expanded', 'false');
            put('exec-map-open', 'Select areas on map');
            refreshMapPresentation();
        }
    }
    function showExecutionMap() {
        const host = $('exec-map-host');
        if (!host || !mapCard || !visible('execution')) return false;
        host.hidden = false;
        if (!host.contains(mapCard)) host.append(mapCard);
        state.panel = 'execution';
        $('exec-map-open')?.setAttribute('aria-expanded', 'true');
        put('exec-map-open', 'Close map');
        openMap();
        refreshMapPresentation();
        return true;
    }
    const originalShowPanel = showPanel;
    showPanel = function (name) {
        restoreMap();
        originalShowPanel(name);
        if (name === 'execution') refreshExecution();
        if (name === 'results') { loadResultJobs().catch(e => put('res-browse-message', e.message)); loadDailyResults(); browseResults(); }
        if (name === 'management') refreshManagement();
    };
    document.querySelectorAll('.nav').forEach(button => {
        button.onclick = () => showPanel(button.dataset.panel);
    });

    let lookupBusy = false;
    async function addAoiByCode() {
        const input = $('exec-aoi-code');
        if (!input || lookupBusy || !geoReady()) return;
        const code = input.value.trim().toUpperCase();
        if (!code) { put('exec-aoi-message', 'Enter an AOI code.'); return; }
        lookupBusy = true;
        const selectionVersion = state.countrySeq;
        refreshExecutionControls();
        put('exec-aoi-message', 'Finding ' + code + '…');
        try {
            const location = await api('/aois/by-code?' + new URLSearchParams({code}));
            if (!visible('execution') || selectionVersion !== state.countrySeq) return;
            const id = Number(location.id);
            if (!Number.isSafeInteger(id) || id <= 0) throw new Error('Invalid AOI identifier returned.');
            if (state.country || state.countryPending) clearCountryRequest();
            state.selected.add(id);
            state.labels.set(id, location.code);
            redrawSelection();
            input.value = '';
            put('exec-aoi-message', location.code + ' selected.');
            if (showExecutionMap() && map) {
                const b = location.bounds;
                if (b && [b.south, b.west, b.north, b.east].every(Number.isFinite)) {
                    map.fitBounds([[b.south, b.west], [b.north, b.east]], {padding: [45, 45], maxZoom: 13});
                } else {
                    map.setView([location.lat, location.lon], 12);
                }
                scheduleCells();
            }
        } catch (error) {
            if (visible('execution')) put('exec-aoi-message', error.message);
        } finally {
            lookupBusy = false;
            refreshExecutionControls();
        }
    }
    bind('exec-aoi-add', 'click', addAoiByCode);
    bind('exec-aoi-code', 'keydown', event => {
        if (event.key === 'Enter') { event.preventDefault(); addAoiByCode(); }
    });
    bind('exec-clear-selection', 'click', () => {
        clearCountryRequest();
        redrawSelection();
        put('exec-aoi-message', 'Selection cleared.');
        refreshExecutionControls();
    });
    bind('exec-map-open', 'click', () => {
        if (!geoReady()) return;
        if (executionMapActive()) restoreMap();
        else showExecutionMap();
        refreshExecutionControls();
    });

    // Scientific execution.
    // The backend owns authentication preflight and the lifecycle lock.
    // Never launch the separate authenticate endpoint before start/resume/retry.
    let readiness = null, chosenJob = '', job = null, detailAoi = null;
    let manualDetail = false, cursor = 0, cursors = [], nextCursor = null;
    let executionBusy = false, executionPolling = false, executionAgain = false, epoch = 0;
    const sessions = new Map(); // In-memory session IDs only; no credentials.
    const missingSessions = new Set();
    function geoReady() {
        return ['giscoAvailable', 'osmAvailable', 'gridAvailable', 'administrativeAvailable']
            .every(key => readiness?.[key] === true);
    }
    function restartReady() {
        return geoReady() &&
            ['scientificPipelineReady', 'dockerAvailable', 'imageAvailable', 'sharedVolumeAvailable', 'scientificContainersIdle']
                .every(key => readiness?.[key] === true) &&
            ['executionRunning', 'authenticationPreflightRunning', 'giscoRunning', 'osmRunning',
                'gridRunning', 'administrativeRunning', 'aoiRunning', 'soilgridsRunning']
                .every(key => readiness?.[key] === false) && state.submitting.size === 0;
    }
    function startReady() {
        return restartReady() && readiness?.executionRetained === false;
    }
    function refreshExecutionControls() {
        if (!$('exec-form')) return;
        const count = state.selected.size;
        const status = job?.status;
        const resumeNeedsCredentials = status === 'CREDENTIALS_REQUIRED' || missingSessions.has(chosenJob);
        const canResume = !executionBusy && restartReady() && resumable.has(status);
        put('exec-selection', number(count) + ' selected AOIs');
        disable('exec-map-open', !geoReady() || executionBusy);
        disable('exec-aoi-code', !geoReady() || lookupBusy || executionBusy);
        disable('exec-aoi-add', !geoReady() || lookupBusy || executionBusy);
        disable('exec-clear-selection', executionBusy || !count);
        disable('exec-run-again', executionBusy || !startReady() || !job || !terminal.has(status) || !(job.totalAois > 0));
        disable('exec-start', executionBusy || lookupBusy || !startReady() || !count || state.countryPending);
        disable('exec-pause', executionBusy || status !== 'RUNNING');
        disable('exec-resume', !canResume || resumeNeedsCredentials);
        if ($('exec-replace')) $('exec-replace').hidden = !resumable.has(status);
        disable('exec-replace', !canResume);
        disable('exec-retry', executionBusy || !restartReady() || !retryable.has(status) || !(job?.failedAois > 0));
        disable('exec-restart-image', executionBusy || !(resumable.has(status) || retryable.has(status)));
        disable('exec-cancel', executionBusy || !status || terminal.has(status) || status === 'CANCEL_REQUESTED');
    }
    function updateDateMode() {
        if (!$('exec-date')) return;
        const fixed = $('exec-date-mode').value === 'FIXED_DATE';
        $('exec-date').disabled = !fixed;
        $('exec-date').required = fixed;
    }
    bind('exec-date-mode', 'change', updateDateMode);
    updateDateMode();

    function clearCredentials() {
        for (const id of ['exec-user', 'exec-password', 'exec-token']) if ($(id)) $(id).value = '';
    }
    async function makeSession() {
        const body = {nasaUsername: $('exec-user').value, nasaPassword: $('exec-password').value,
            copernicusApiToken: $('exec-token').value};
        try {
            const response = await request(authApi, 'POST', body);
            if (!response?.sessionId) throw new Error('Authentication session was not created.');
            return response.sessionId;
        } finally { clearCredentials(); }
    }
    async function closeUnused(id) {
        if (!id) return;
        try { await request(authApi + '/' + id, 'DELETE'); } catch (_) { /* session may already be gone */ }
    }
    async function withNewCredentials(run) {
        if (!$('exec-form').reportValidity()) return;
        const id = await makeSession();
        try {
            put('exec-auth', 'Verifying provider credentials through the execution service…');
            return await run(id);
        } catch (error) {
            // HTTP client rejection is a known unsuccessful submission.
            // On network/server failure the server might already own the session;
            // do not close it blindly and risk interrupting accepted work.
            if (error.status >= 400 && error.status < 500) await closeUnused(id);
            put('exec-auth', 'Execution was not confirmed. Check the current job status.');
            throw error;
        }
    }
    async function executionAction(run) {
        if (executionBusy) return;
        executionBusy = true;
        refreshExecutionControls();
        put('exec-message', '');
        try { await run(); }
        catch (error) { put('exec-message', error.message); }
        finally {
            executionBusy = false;
            refreshExecutionControls();
            await refreshExecution();
            poll();
        }
    }
    // Execution configuration: no credentials are submitted until Start.
    const resourceRefreshMs = 10000;
    let configurationDraft = null, resourceAssessment = null;
    let configurationBusy = false, configurationTimer, configurationRequest = null;
    let workerSelectionEdited = false;
    const configurationDialog = document.createElement('dialog');
    configurationDialog.id = 'exec-configuration-dialog';
    configurationDialog.className = 'execution-configuration-dialog';
    configurationDialog.setAttribute('aria-labelledby', 'cfg-title');
    const configurationTemplate = $('execution-configuration-template');
    const configurationTemplateReady = Boolean(configurationTemplate?.content && [
        'cfg-title', 'cfg-hardware', 'cfg-activity', 'cfg-workers', 'cfg-workers-help',
        'cfg-minimum-coverage', 'cfg-recommendation', 'cfg-usability', 'cfg-message', 'cfg-cancel', 'cfg-refresh', 'cfg-start'
    ].every(id => configurationTemplate.content.querySelector('#' + id)));
    // The Thymeleaf template is the sole source of dialog markup. If it is
    // missing or incomplete, do not allow any execution to bypass configuration.
    if (configurationTemplateReady) {
        configurationDialog.append(configurationTemplate.content.cloneNode(true));
        document.body.append(configurationDialog);
    }
    function requireConfigurationTemplate() {
        if (configurationTemplateReady) return true;
        put('exec-message', 'Execution configuration unavailable. Reload the dashboard and try again.');
        return false;
    }
    const workerInput = $('cfg-workers');
    const coverageInput = $('cfg-minimum-coverage');
    const coverageValid = () => coverageInput.checkValidity() && Number.isFinite(coverageInput.valueAsNumber);
    const activityNames = ['Everyday tasks', 'Video streaming', 'Coding & Development', 'Gaming & Heavy workloads'];
    const statusLabels = new Map([
        ['AVAILABLE', 'Comfortable'], ['LIMITED', 'Limited'],
        ['NOT_RECOMMENDED', 'Not recommended'], ['UNKNOWN', 'Unknown']
    ]);

    function stopConfigurationRefresh() {
        clearTimeout(configurationTimer);
        configurationRequest?.abort();
        configurationRequest = null;
    }
    function closeConfiguration() {
        stopConfigurationRefresh();
        configurationDraft = null;
        resourceAssessment = null;
        configurationDialog.close();
    }
    function configurationWorkers() { return workerInput?.valueAsNumber ?? NaN; }
    function validWorkerCount(w) { return Number.isSafeInteger(w) && w >= 1 && w <= 2147483647; }
    function configurationAllowed() {
        const w = configurationWorkers();
        return Boolean(configurationDraft && !configurationBusy && startReady() && (!configurationDraft.rerunId || (chosenJob === configurationDraft.rerunId && terminal.has(job?.status))) &&
            coverageValid() && validWorkerCount(w) && w <= (resourceAssessment?.recommendation?.maximumWorkers ?? 0));
    }
    function configurationMessage(text, tone = '') {
        $('cfg-message').className = tone;
        put('cfg-message', text);
    }
    function renderActivities(items = []) {
        const statuses = new Map(items.map(item => [item.activity, item.status]));
        clear('cfg-usability');
        for (const name of activityNames) {
            const row = document.createElement('div');
            const label = document.createElement('span');
            const badge = document.createElement('span');
            const status = statuses.get(name);
            row.setAttribute('role', 'listitem');
            label.textContent = name;
            badge.dataset.status = statusLabels.has(status) ? status : 'UNKNOWN';
            badge.textContent = statusLabels.get(badge.dataset.status);
            row.append(label, badge);
            $('cfg-usability').append(row);
        }
    }
    function renderWorkerLimits() {
        const r = resourceAssessment?.recommendation;
        const w = configurationWorkers();
        const invalid = !validWorkerCount(w) || (r && w > r.maximumWorkers);
        workerInput.setAttribute('aria-invalid', String(Boolean(invalid && (workerSelectionEdited || workerInput.value))));
        if (!r) return;
        const {recommendedWorkers: recommended, maximumWorkers: maximum} = r;
        const tone = maximum === 0 || invalid ? 'error' : w > recommended ? 'warning' : 'success';
        $('cfg-recommendation').className = tone;
        put('cfg-recommendation', 'Recommended: ' + recommended + ' · Maximum: ' + maximum);
        if (!maximum) {
            configurationMessage(r.reason || 'No workers available. Refresh and try again.', 'error');
        } else if (w > maximum) {
            configurationMessage('Choose up to ' + maximum + (maximum === 1 ? ' worker.' : ' workers.'), 'error');
        } else if (!validWorkerCount(w)) {
            configurationMessage(!workerSelectionEdited && !recommended
                ? 'Even one worker may slow down your computer. Choose a worker count to continue.'
                : 'Enter a whole number from 1 to ' + maximum + '.', 'warning');
        } else if (w > recommended) {
            configurationMessage('Your computer may slow down. Choose fewer workers for other tasks.', 'warning');
        } else {
            configurationMessage('Activity ratings are estimates based on available CPU and RAM.');
        }
    }
    function renderConfigurationResources(data, requested) {
        const a = data?.assessment, r = a?.recommendation;
        const {host, docker, storage} = a?.snapshot || {};
        if (!Number.isInteger(r?.maximumWorkers) || !Number.isInteger(r?.recommendedWorkers) ||
            r.recommendedWorkers < 0 || r.maximumWorkers < r.recommendedWorkers ||
            (r.maximumWorkers > 0 && (!host || !docker || !storage))) {
            throw new Error('Invalid resource assessment');
        }
        resourceAssessment = a;
        const describe = x => x ? number(x.logicalCpuCount) + ' logical CPUs · ' + size(x.totalMemoryBytes) + ' RAM' : 'Unavailable';
        const activity = x => x ? Math.round(x.cpuUsagePercent) + '% CPU · ' + size(x.availableMemoryBytes) + ' RAM free' : 'Unavailable';
        put('cfg-hardware', 'Host: ' + describe(host) + ' | Docker: ' + describe(docker) + ' | Disk free: ' + size(storage?.availableBytes));
        put('cfg-activity', 'Host: ' + activity(host) + ' | Docker: ' + activity(docker));
        if (r.maximumWorkers > 0) workerInput.max = String(r.maximumWorkers);
        else workerInput.removeAttribute('max');
        workerInput.disabled = r.maximumWorkers === 0;
        if (!workerSelectionEdited && !workerInput.value && r.recommendedWorkers > 0) {
            workerInput.value = String(r.recommendedWorkers);
        }
        renderWorkerLimits();
        const w = configurationWorkers();
        const matches = (data.selectedWorkers ?? requested) === w;
        renderActivities(matches && validWorkerCount(w) && w <= r.maximumWorkers && Array.isArray(data.usability)
            ? data.usability : []);
    }
    async function refreshConfiguration(initial = false) {
        if (!configurationDraft || !configurationTemplateReady) return;
        stopConfigurationRefresh();
        if (initial) {
            resourceAssessment = null;
            workerSelectionEdited = false;
            workerInput.value = '';
            workerInput.removeAttribute('max');
            workerInput.removeAttribute('aria-invalid');
            workerInput.disabled = true;
            for (const id of ['cfg-hardware', 'cfg-activity', 'cfg-recommendation']) clear(id);
            renderActivities();
            configurationMessage('Checking available resources…');
        }
        configurationBusy = true;
        disable('cfg-start', true);
        const controller = new AbortController();
        configurationRequest = controller;
        const timeout = setTimeout(() => controller.abort(), 9000);
        const started = Date.now();
        const w = configurationWorkers();
        const url = '/api/execution/resources' + (validWorkerCount(w) ? '?workers=' + w : '');
        try {
            const response = await fetch(url, {cache: 'no-store', credentials: 'same-origin', signal: controller.signal});
            if (!response.ok) throw new Error('Resource check failed');
            const data = await response.json();
            if (configurationRequest !== controller) return;
            renderConfigurationResources(data, w);
        } catch (_) {
            if (configurationRequest !== controller) return;
            resourceAssessment = null;
            workerInput.removeAttribute('max');
            for (const id of ['cfg-hardware', 'cfg-activity', 'cfg-recommendation']) clear(id);
            renderActivities();
            configurationMessage('Could not check resources. Refresh or wait for the next check.', 'error');
        } finally {
            clearTimeout(timeout);
            if (configurationRequest === controller) {
                configurationRequest = null;
                configurationBusy = false;
                disable('cfg-start', !configurationAllowed());
                const delay = Math.max(1000, resourceRefreshMs - (Date.now() - started));
                configurationTimer = setTimeout(() => refreshConfiguration(), delay);
            }
        }
    }
    bind('cfg-cancel', 'click', closeConfiguration);
    configurationDialog.addEventListener('cancel', event => { event.preventDefault(); closeConfiguration(); });
    bind('cfg-refresh', 'click', () => refreshConfiguration());
    bind('cfg-workers', 'input', () => {
        if (!configurationDraft) return;
        stopConfigurationRefresh();
        workerSelectionEdited = true;
        configurationBusy = true;
        disable('cfg-start', true);
        renderWorkerLimits();
        renderActivities();
        configurationTimer = setTimeout(() => refreshConfiguration(), 300);
    });
    bind('cfg-minimum-coverage', 'input', () => disable('cfg-start', !configurationAllowed()));
    bind('cfg-start', 'click', () => {
        if (!configurationAllowed()) return;
        const draft = configurationDraft, parallelWorkers = configurationWorkers(), minimumNisarCoveragePercent = coverageInput.valueAsNumber;
        closeConfiguration();
        executionAction(() => withNewCredentials(async sid => {
            const accepted = draft.rerunId ? await request(jobApi + '/' + draft.rerunId + '/run-again', 'POST', {authenticationSessionId: sid, workers: parallelWorkers, jobName: draft.configuration.jobName}) : await request(jobApi, 'POST', {
                authenticationSessionId: sid, executionScope: 'SELECTED_AOIS', aoiIds: draft.aoiIds,
                configuration: {...draft.configuration, parallelWorkers, minimumNisarCoveragePercent}
            });
            sessions.set(accepted.id, sid);
            chooseJob(accepted.id);
            put('exec-auth', 'Provider credentials verified.');
            put('exec-message', 'Execution accepted.');
        }));
    });
    bind('exec-run-again', 'click', () => {
        if ($('exec-run-again').disabled || configurationDialog.open || !requireConfigurationTemplate()) return;
        const jobName = $('exec-job-name').value.trim();
        if (!jobName || /[\x00-\x1f\x7f-\x9f]/.test(jobName)) { put('exec-message', 'Enter a valid name for the new job.'); $('exec-job-name').focus(); return; }
        if (!$('exec-form').reportValidity()) return;
        configurationDraft = {rerunId: chosenJob, configuration: {jobName}};
        coverageInput.value = String(job?.configuration?.minimumNisarCoveragePercent ?? 90);
        coverageInput.disabled = true;
        put('cfg-title', 'Run Again — Execution Configuration');
        put('cfg-start', 'Run Again');
        configurationDialog.showModal();
        refreshConfiguration(true);
    });
    bind('exec-form', 'submit', event => {
        event.preventDefault();
        if ($('exec-start').disabled || configurationDialog.open || !requireConfigurationTemplate()) return;
        const jobName = $('exec-job-name').value.trim();
        if (!jobName || /[\x00-\x1f\x7f-\x9f]/.test(jobName)) { put('exec-message', 'Enter a valid job name.'); $('exec-job-name').focus(); return; }
        const aoiIds = [...state.selected];
        const mode = $('exec-date-mode').value;
        const target = mode === 'FIXED_DATE' ? $('exec-date').value : null;
        if (mode === 'FIXED_DATE' && !target) { put('exec-message', 'Choose a fixed date.'); return; }
        if (!aoiIds.length || !$('exec-form').reportValidity()) return;
        coverageInput.disabled = false;
        coverageInput.value = '90';
        put('cfg-title', 'Execution Configuration');
        put('cfg-start', 'Start Execution');
        configurationDraft = {aoiIds, configuration: {jobName, satelliteMission: 'NISAR', targetDateMode: mode,
            targetDate: target, minimumDryAcquisitions: Number($('exec-min').value)}};
        configurationDialog.showModal();
        refreshConfiguration(true);
    });
    function useLatestImage(retry) {
        const choice = $('exec-restart-image')?.value || 'default';
        return choice === 'latest' || (choice === 'default' && retry);
    }
    function restartJob(retry, replace) {
        const id = chosenJob;
        if (!id) return;
        const body = {useLatestImage: useLatestImage(retry)};
        if (body.useLatestImage && !confirm('Use the current Python image? Compatible retained data may be reused.')) return;
        const send = async sid => {
            if (sid) body.authenticationSessionId = sid;
            await request(jobApi + '/' + id + (retry ? '/retry' : '/resume'), 'POST', body);
            if (sid) sessions.set(id, sid);
            missingSessions.delete(id);
            put('exec-auth', 'Provider credentials verified.');
            put('exec-message', retry ? 'Retry accepted.' : 'Resume accepted.');
        };
        executionAction(async () => {
            try {
                if (replace || retry) await withNewCredentials(send);
                else await send(null);
            } catch (error) {
                if (/credentials|authentication session/i.test(error.message)) missingSessions.add(id);
                throw error;
            }
        });
    }
    bind('exec-resume', 'click', () => { if (!$('exec-resume').disabled) restartJob(false, false); });
    bind('exec-replace', 'click', () => { if (!$('exec-replace').disabled) restartJob(false, true); });
    bind('exec-retry', 'click', () => { if (!$('exec-retry').disabled) restartJob(true, true); });
    bind('exec-pause', 'click', () => {
        if (!$('exec-pause').disabled) executionAction(() => request(jobApi + '/' + chosenJob + '/pause', 'POST'));
    });
    bind('exec-cancel', 'click', () => {
        if (!$('exec-cancel').disabled && confirm('Cancel this execution job? Saved scientific results will remain.')) {
            executionAction(() => request(jobApi + '/' + chosenJob + '/cancel', 'POST'));
        }
    });
    function chooseJob(id) {
        chosenJob = id || '';
        job = null;
        detailAoi = null;
        manualDetail = false;
        cursor = 0;
        cursors = [];
        nextCursor = null;
        epoch++;
        clear('exec-aois');
        clear('exec-history');
        put('exec-running-aoi', '');
        put('exec-job-status', chosenJob ? 'Loading job…' : 'No job selected.');
        put('exec-job-counts', '');
        put('exec-progress-title', 'Select an AOI to inspect its progress.');
        put('exec-progress-text', 'No measured progress.');
        meter('exec-job-meter', null);
        meter('exec-progress-meter', null);
        refreshExecutionControls();
    }
    bind('exec-jobs', 'change', () => { chooseJob($('exec-jobs').value); refreshExecution(); });
    bind('exec-prev', 'click', () => { if (cursors.length) { cursor = cursors.pop(); epoch++; refreshExecution(); } });
    bind('exec-next', 'click', () => { if (nextCursor != null) { cursors.push(cursor); cursor = nextCursor; epoch++; refreshExecution(); } });
    bind('exec-refresh', 'click', refreshExecution);
    async function refreshExecution() {
        if (!visible('execution') || !$('exec-form')) return;
        if (executionPolling) { executionAgain = true; return; }
        executionPolling = true;
        const initialEpoch = epoch;
        try {
            const [available, jobs] = await Promise.all([request(jobApi + '/availability'), request(jobApi + '?limit=100')]);
            if (initialEpoch !== epoch) { executionAgain = true; return; }
            readiness = available;
            put('exec-readiness', startReady() ? 'Ready to execute.' :
                available.authenticationPreflightRunning ? 'Provider verification in progress.' :
                available.executionRunning ? 'Scientific execution in progress.' :
                !geoReady() ? 'Complete Geographic Initialization in AOI – SoilGrids first.' :
                available.executionRetained ? 'Resume or cancel the retained job before starting another job.' :
                'Wait for Docker, the scientific pipeline, image and acquisition services to be ready.');
            const individualJobs = jobs.filter(j => j.scope === 'SELECTED_AOIS' && j.configuration?.satelliteMission === 'NISAR');
            const select = $('exec-jobs');
            if (chosenJob && !individualJobs.some(j => j.id === chosenJob)) chooseJob('');
            if (!chosenJob && individualJobs.length) chooseJob((individualJobs.find(j => !terminal.has(j.status)) || individualJobs[0]).id);
            select.replaceChildren(new Option('Select job', ''), ...individualJobs.map(j => new Option((j.jobName || j.configuration?.jobName || j.id) + ' · ' + j.status, j.id)));
            select.value = chosenJob;
            if (!chosenJob) return;

            const id = chosenJob, token = epoch, after = cursor;
            const [j, aois, running] = await Promise.all([
                request(jobApi + '/' + id),
                request(jobApi + '/' + id + '/aois?after=' + after + '&limit=100'),
                request(jobApi + '/' + id + '/running-aoi')
            ]);
            if (token !== epoch) return;
            job = j;
            const processed = (j.completedAois || 0) + (j.failedAois || 0) + (j.insufficientAois || 0) + (j.cancelledAois || 0);
            meter('exec-job-meter', j.totalAois ? 100 * processed / j.totalAois : null);
            put('exec-job-status', j.status + ' · ' + (j.message || ''));
            put('exec-job-counts', fmt(processed) + ' / ' + fmt(j.totalAois) + ' processed · ' +
                fmt(j.completedAois) + ' complete · ' + fmt(j.failedAois) + ' failed · ' +
                fmt(j.insufficientAois) + ' insufficient · ' + fmt(j.cancelledAois) + ' cancelled');
            clear('exec-aois');
            for (const a of aois) row('exec-aois', [a.aoiCode, a.batchNumber, a.status, a.stage, dailyDate(a.targetDate)]);
            nextCursor = aois.length === 100 ? aois.at(-1).sequenceNumber : null;
            disable('exec-next', nextCursor == null);
            disable('exec-prev', !cursors.length);
            put('exec-page', 'Page ' + (cursors.length + 1));
            const active = running?.runningAoi;
            const activeAois = new Map(aois.filter(a => a.status === 'RUNNING').map(a => [a.aoiId, a]));
            if (active) activeAois.set(active.aoiId, active);
            put('exec-running-aoi', activeAois.size ? 'Active AOIs (current page and reported active AOI): ' +
                [...activeAois.values()].map(a => a.aoiCode + ' · ' + a.stage).join(' | ') : 'No AOI currently reported running.');
            const sid = sessions.get(id);
            if (terminal.has(j.status)) { sessions.delete(id); missingSessions.delete(id); }
            else if (sid) {
                try {
                    const status = await request(authApi + '/' + sid + '/status');
                    if (token === epoch) put('exec-auth', 'NASA: ' + fmt(status.nasaStatus) + ' · Copernicus: ' + fmt(status.copernicusStatus));
                } catch (error) {
                    if (error.status === 404) { sessions.delete(id); missingSessions.add(id); }
                    put('exec-auth', 'Authentication session status unavailable.');
                }
            } else if (j.status === 'CREDENTIALS_REQUIRED' || missingSessions.has(id)) {
                put('exec-auth', 'Re-enter provider credentials.');
            }
        } catch (error) {
            readiness = null;
            put('exec-readiness', 'Execution API unavailable.');
            put('exec-message', error.message);
        } finally {
            executionPolling = false;
            refreshExecutionControls();
            if (executionAgain) { executionAgain = false; queueMicrotask(refreshExecution); }
        }
    }

    // Results: the permanent database contains daily means and run counts.
    // Do not infer sample statistics, track geometry or job provenance from
    // the aggregate; do not read deleted temporary JSON/GeoJSON files.
    const resultLimit = 50;
    let resultOffset = 0, resultSeq = 0, resultHasNext = false;
    let resultFilters = null;

    function readResultFilters() {
        const form = $('res-form');
        const data = new FormData(form);
        return {
            jobId: $('res-job').value,
            code: String(data.get('aoiCode') || '').trim().toUpperCase(),
            from: String(data.get('acquisitionFrom') || ''),
            to: String(data.get('acquisitionTo') || '')
        };
    }
    function renderDailySeries(rows) {
        clear('res-body');
        for (const result of rows) {
            row('res-body', [result.aoiCode, dailyDate(result.acquisitionDate), result.mean, result.runCount, result.measurementUnit]);
        }

        // Plot exactly the displayed page. Table values remain the source of
        // truth; chronological intervals follow the acquisition dates.
        const canvas = $('res-series');
        if (!canvas) return;
        const ctx = canvas.getContext('2d');
        if (!ctx) return;
        const width = canvas.width, height = canvas.height;
        ctx.clearRect(0, 0, width, height);
        const points = rows.filter(r => r.mean != null && Number.isFinite(Number(r.mean)))
            .map(r => ({x: Date.parse(r.acquisitionDate + 'T00:00:00Z'), y: Number(r.mean), unit: r.measurementUnit}))
            .filter(r => Number.isFinite(r.x)).sort((a,b) => a.x-b.x);
        if (!points.length || new Set(points.map(p => p.unit)).size > 1) return;
        const left = 90, right = width - 25, top = 22, bottom = height - 42;
        const minX = points[0].x, maxX = points.at(-1).x;
        let minY = Math.min(...points.map(p => p.y)), maxY = Math.max(...points.map(p => p.y));
        if (maxY === minY) { const delta = Math.max(Math.abs(minY) * 0.05, 0.000001); minY -= delta; maxY += delta; }
        const x = value => minX === maxX ? (left + right) / 2 : left + (value-minX)/(maxX-minX)*(right-left);
        const y = value => bottom - (value-minY)/(maxY-minY)*(bottom-top);
        ctx.font = '12px system-ui, sans-serif';
        ctx.strokeStyle = '#b8c2c8';
        ctx.fillStyle = '#657580';
        ctx.textAlign = 'right';
        for (let i=0; i<=4; i++) {
            const value = minY + (maxY-minY)*i/4, py = y(value);
            ctx.beginPath(); ctx.moveTo(left,py); ctx.lineTo(right,py); ctx.stroke();
            ctx.fillText(Number(value.toPrecision(5)).toString(), left-8, py+4);
        }
        const ticks = [...new Set(points.map(p => p.x))];
        let lastLabel = -Infinity;
        for (const value of ticks) {
            const px = x(value);
            if (value !== maxX && (px - lastLabel < 90 || (value !== minX && x(maxX) - px < 90))) continue;
            ctx.textAlign = value === minX && minX !== maxX ? 'left' : value === maxX && minX !== maxX ? 'right' : 'center';
            ctx.fillText(dailyDate(new Date(value).toISOString().slice(0,10)), px, bottom+23);
            lastLabel = px;
        }
        ctx.strokeStyle = colors.selected; ctx.fillStyle = colors.selected; ctx.lineWidth = 2;
        ctx.beginPath();
        points.forEach((point,i) => { if (i===0) ctx.moveTo(x(point.x),y(point.y)); else ctx.lineTo(x(point.x),y(point.y)); });
        ctx.stroke();
        for (const point of points) {
            ctx.beginPath(); ctx.arc(x(point.x),y(point.y),3.5,0,Math.PI*2); ctx.fill();
        }
        ctx.lineWidth = 1;
    }
    let resultsMap, resultsLayer, resultsCountriesLayer;
    let resultJobsSeq = 0;
    async function loadResultJobs() {
        const seq = ++resultJobsSeq;
        const jobs = await request(jobApi + '?limit=100');
        if (seq !== resultJobsSeq) return;
        const select = $('res-job'), previous = select.value;
        select.replaceChildren(new Option('All jobs', ''), ...jobs.filter(j => j.scope === 'SELECTED_AOIS' && j.configuration?.satelliteMission === 'NISAR').map(j => new Option(j.jobName || j.configuration?.jobName || j.id, j.id)));
        if ([...select.options].some(o => o.value === previous)) select.value = previous;
    }
    function openResultHistory(code) {
        $('res-form').elements.aoiCode.value = code;
        const dialog = $('res-history-dialog');
        put('res-history-job', 'Combined history across all contributing jobs');
        if (!dialog.open) dialog.showModal();
        resultFilters = readResultFilters(); resultOffset = 0; loadDailyResults();
    }
    bind('res-history-close', 'click', () => $('res-history-dialog').close());
    async function renderResultsMap(items, token) {
        const host = $('res-map');
        if (!host) return;
        if (!window.L) { put('res-map-message', 'Leaflet unavailable. Use the results table.'); return; }
        host.hidden = false;
        if (!resultsMap) {
            resultsMap = L.map(host, {preferCanvas: true, maxZoom: 16, attributionControl: false});
            resultsMap.fitBounds(EUROPE_VIEW);
            resultsCountriesLayer = L.geoJSON(null, {interactive: false, style: {color: '#8297a5', weight: 1, fillColor: '#e5e9ec', fillOpacity: .55}}).addTo(resultsMap);
            resultsLayer = L.featureGroup().addTo(resultsMap);
            api('/countries').then(data => { resultsCountriesLayer.addData(data); resultsLayer.eachLayer(layer => layer.bringToFront()); }).catch(e => notice('Results map outlines unavailable: ' + e.message, true));
        }
        resultsMap.invalidateSize({pan: false});
        resultsLayer.clearLayers();
        const locations = await Promise.allSettled(items.map(a => api('/aois/by-code?' + new URLSearchParams({code: a.aoiCode}))));
        if (token !== browseSeq) return;
        let count = 0;
        locations.forEach((entry, i) => {
            if (entry.status !== 'fulfilled') return;
            const loc = entry.value, b = loc.bounds, code = items[i].aoiCode;
            let layer;
            if (b && [b.south,b.west,b.north,b.east].every(Number.isFinite)) {
                layer = L.rectangle([[b.south,b.west],[b.north,b.east]], {color: colors.aoi, weight: 1, fillOpacity: .5});
            } else if ([loc.lat,loc.lon].every(Number.isFinite)) {
                layer = L.circleMarker([loc.lat,loc.lon], {radius: 5, color: colors.aoi});
            } else return;
            const tip = document.createElement('span'); tip.textContent = code;
            layer.bindTooltip(tip).on('click', () => openResultHistory(code)).addTo(resultsLayer); count++;
        });
        if (count) resultsMap.fitBounds(resultsLayer.getBounds(), {padding: [20,20], maxZoom: 13});
        put('res-map-message', count + ' / ' + items.length + ' processed AOIs on this page. Click an AOI to view history.');
    }
    let browseOffset = 0, browseSeq = 0, boundarySeq = 0, countriesReady = false;
    async function loadResultCountries() {
        if (countriesReady) return;
        const data = await api('/countries');
        const select = $('res-country');
        select.replaceChildren(new Option('All countries', ''));
        for (const f of [...data.features].sort((a,b) => a.properties.name.localeCompare(b.properties.name)))
            select.append(new Option(f.properties.name, f.properties.code));
        countriesReady = true;
    }
    async function resultBoundaries(parent, depth) {
        const token = ++boundarySeq, country = $('res-country').value, host = $('res-boundaries');
        while (host.children.length > depth) host.lastElementChild.remove();
        if (!country) return;
        try {
            const options = await api('/administrative/' + encodeURIComponent(country) + '/children' +
                (parent ? '?' + new URLSearchParams({parentId: parent}) : ''));
            if (token !== boundarySeq || !options.length) return;
            const label = document.createElement('label'), select = document.createElement('select');
            label.append(administrativeLabel(options), select);
            select.append(new Option('All', ''));
            for (const o of options) select.append(new Option(o.name || o.nameEnglish || o.id, o.id));
            select.onchange = () => { if (select.value) resultBoundaries(select.value, depth + 1); else { ++boundarySeq; while (host.children.length > depth + 1) host.lastElementChild.remove(); } browseOffset = 0; browseResults(); };
            host.append(label);
        } catch (e) { if (token === boundarySeq) put('res-browse-message', e.message); }
    }
    async function browseResults() {
        const token = ++browseSeq, country = $('res-country').value;
        resultsLayer?.clearLayers(); put('res-map-message', '');
        clear('res-browse-body'); disable('res-browse-prev', true); disable('res-browse-next', true);
        const f = readResultFilters(), q = new URLSearchParams({limit: '50', offset: String(browseOffset)});
        if (country) q.set('countryCode', country);
        put('res-browse-message', 'Loading processed AOIs…');
        const ids = [...$('res-boundaries').querySelectorAll('select')].map(x => x.value).filter(Boolean);
        if (f.jobId) q.set('jobId', f.jobId);
        if (country && ids.length) q.set('boundaryId', ids.at(-1));
        try {
            const page = await request(resultApi + '/daily/aois?' + q);
            if (token !== browseSeq) return;
            for (const a of page.items) row('res-browse-body', [a.aoiCode, a.firstAcquisitionDate, a.lastAcquisitionDate, a.dailyCount], {
                label: 'View', run: () => openResultHistory(a.aoiCode)
            });
            put('res-browse-message', page.items.length ? 'Processed AOIs · page ' + (browseOffset / 50 + 1) : 'No matching processed AOIs.');
            disable('res-browse-prev', browseOffset === 0); disable('res-browse-next', !page.hasNext);
            renderResultsMap(page.items, token).catch(e => { if (token === browseSeq) put('res-map-message', e.message); });
        } catch (e) { if (token === browseSeq) put('res-browse-message', e.message); }
    }
    bind('res-job', 'change', () => { resultFilters = null; ++resultSeq; browseOffset = 0; browseResults(); });
    bind('res-country', 'change', () => { resultBoundaries(null, 0); browseOffset = 0; browseResults(); });
    bind('res-browse', 'click', () => { browseOffset = 0; browseResults(); });
    for (const id of ['res-job', 'res-country', 'res-boundaries']) {
        bind(id, 'keydown', event => {
            if (event.key === 'Enter' && !event.repeat) {
                browseOffset = 0; browseResults();
            }
        });
    }
    bind('res-browse-prev', 'click', () => { browseOffset = Math.max(0, browseOffset - 50); browseResults(); });
    bind('res-browse-next', 'click', () => { browseOffset += 50; browseResults(); });
    async function loadDailyResults() {
        if (!visible('results') || !$('res-form')) return;
        loadResultCountries().catch(e => put('res-browse-message', e.message));
        const seq = ++resultSeq;
        put('res-message', 'Loading…');
        disable('res-prev', true); disable('res-next', true);
        try {
            const summary = await request(resultApi + '/daily/summary');
            if (seq !== resultSeq) return;
            put('res-aois', number(summary.processedAois));
            put('res-total', number(summary.availableResults));
            const f = resultFilters || (resultFilters = readResultFilters());
            if (!f.code) {
                renderDailySeries([]);
                put('res-page', '—');
                put('res-message', 'Enter an AOI code to view its acquisition history.');
                return;
            }
            if (f.from && f.to && f.from > f.to) throw new Error('Acquisition start date cannot be after end date.');
            const aoi = await api('/aois/by-code?' + new URLSearchParams({code: f.code}));
            const query = new URLSearchParams({limit: String(resultLimit + 1), offset: String(resultOffset)});
            if (f.from) query.set('acquisitionFrom', f.from);
            if (f.to) query.set('acquisitionTo', f.to);
            const data = await request(resultApi + '/daily/aoi/' + aoi.id + '?' + query);
            if (seq !== resultSeq) return;
            resultHasNext = data.length > resultLimit;
            const rows = data.slice(0, resultLimit);
            renderDailySeries(rows);
            put('res-page', rows.length ? number(resultOffset + 1) + '–' + number(resultOffset + rows.length) : '—');
            put('res-message', rows.length ? aoi.code + ' · UTC acquisition dates' : 'No daily results for this AOI and date range.');
            disable('res-prev', resultOffset === 0);
            disable('res-next', !resultHasNext);
        } catch (error) {
            if (seq === resultSeq) {
                renderDailySeries([]);
                put('res-page', '—');
                put('res-message', error.message);
                disable('res-prev', resultOffset === 0);
            }
        }
    }
    bind('res-form', 'submit', event => {
        event.preventDefault();
        resultFilters = readResultFilters(); resultOffset = 0; loadDailyResults();
    });
    bind('res-reset', 'click', () => { $('res-form').reset(); resultFilters = readResultFilters(); resultOffset = 0; loadDailyResults(); });
    bind('res-refresh', 'click', () => { loadResultJobs().catch(e => put('res-browse-message', e.message)); resultFilters = readResultFilters(); resultOffset = 0; loadDailyResults(); browseResults(); });
    bind('res-prev', 'click', () => { resultOffset = Math.max(0,resultOffset-resultLimit); loadDailyResults(); });
    bind('res-next', 'click', () => { if (resultHasNext) { resultOffset += resultLimit; loadDailyResults(); } });

    // Individual management: read-only storage measurements and explicit
    // server-owned deletion preview. No scientific aggregate deletion.
    let managementSeq = 0, previewSeq = 0, preview = null, managementBusy = false;
    function renderManagementButtons() {
        disable('mgmt-delete-temp', managementBusy || !preview?.summary?.canDeleteTemporaryFiles);
        disable('mgmt-delete-job', managementBusy || !preview?.summary?.canDeleteJob);
    }
    function clearPreview() {
        ++previewSeq;
        preview = null;
        clear('mgmt-files');
        if ($('mgmt-preview')?.open) $('mgmt-preview').close();
        renderManagementButtons();
    }
    async function refreshManagement() {
        if (!visible('management') || !$('mgmt-jobs') || managementBusy) return;
        const seq = ++managementSeq;
        clearPreview();
        put('mgmt-message', 'Loading…');
        const [storage, jobs] = await Promise.allSettled([
            request('/api/management/storage'), request(managementApi + '?' + new URLSearchParams({limit: '100', search: $('mgmt-search').value.trim()}))
        ]);
        if (seq !== managementSeq) return;
        const errors = [];
        if (storage.status === 'fulfilled') {
            const s = storage.value;
            put('mgmt-storage-root', s.storageRoot);
            put('mgmt-total', size(s.totalBytes));
            put('mgmt-used', size(s.usedBytes));
            put('mgmt-free', size(s.usableBytes));
            put('mgmt-storage-warning', s.belowRecommendedSpace ?
                'Free space is below the recommended ' + size(s.recommendedFreeBytes) + '.'
                : '');
        } else {
            for (const id of ['mgmt-storage-root','mgmt-total','mgmt-used','mgmt-free','mgmt-storage-warning']) put(id, '—');
            errors.push(storage.reason.message);
        }
        clear('mgmt-jobs');
        if (jobs.status === 'fulfilled') {
            for (const summary of jobs.value) {
                const j = summary.job;
                row('mgmt-jobs', [j.jobName || j.configuration?.jobName || j.id, j.status, dateTime(j.createdAt), j.totalAois, j.completedAois,
                    j.failedAois, summary.batchCount, summary.retainedBatchCount], {
                    label: 'Inspect files', run: () => inspectJob(j.id)
                });
            }
            if (!jobs.value.length) put('mgmt-message', 'No Individual jobs found.');
            else put('mgmt-message', '');
        } else errors.push(jobs.reason.message);
        if (errors.length) put('mgmt-message', errors.join(' · '));
    }
    async function inspectJob(id) {
        if (managementBusy) return;
        clearPreview();
        const seq = ++previewSeq;
        put('mgmt-message', 'Inspecting job-owned files…');
        try {
            const data = await request(managementApi + '/' + id + '/deletion-preview');
            if (seq !== previewSeq) return;
            preview = data;
            if (!$('mgmt-preview').open) $('mgmt-preview').showModal();
            put('mgmt-preview-job', data.summary.job.jobName || data.summary.job.configuration?.jobName || data.summary.job.id);
            put('mgmt-preview-status', data.summary.job.status);
            put('mgmt-preview-size', size(data.estimatedReclaimableBytes));
            put('mgmt-preview-note', 'Scientific results and the aggregation ledger are preserved. ' +
                (data.summary.requiresDiscardRetryData ? 'Deleting this job also discards its retry data. ' : '') +
                'Unattributed result files are excluded from deletion.');
            for (const item of data.files || []) row('mgmt-files', [item.relativePath, size(item.logicalBytes)]);
            put('mgmt-message', '');
            renderManagementButtons();
        } catch (error) { if (seq === previewSeq) put('mgmt-message', error.message); }
    }
    async function deleteJob(mode) {
        if (!preview || managementBusy) return;
        const id = preview.summary.job.id;
        managementBusy = true;
        renderManagementButtons();
        try {
            // Refresh the preview before showing the destructive confirmation.
            const current = await request(managementApi + '/' + id + '/deletion-preview');
            const history = mode === 'JOB_AND_TEMPORARY_FILES';
            if (!(history ? current.summary.canDeleteJob : current.summary.canDeleteTemporaryFiles)) {
                throw new Error('Deletion is no longer available for this job.');
            }
            if (!confirm((history ? 'Delete the job history and owned temporary files?' : 'Delete only the job-owned temporary files?') +
                '\nJob: ' + id + '\nEstimated space: ' + size(current.estimatedReclaimableBytes) +
                '\nScientific results and aggregation ledger will be preserved.')) return;
            const discardRetryData = history && current.summary.requiresDiscardRetryData;
            if (discardRetryData && !confirm('Permanently discard retained retry data and the ability to retry this job?')) return;
            const result = await request(managementApi + '/' + id + '/delete', 'POST',
                {mode, confirmed: true, discardRetryData: Boolean(discardRetryData)});
            managementBusy = false;
            await refreshManagement();
            put('mgmt-message', 'Deletion completed. Estimated space removed: ' +
                size(result.estimatedRemovedBytes) + '. Scientific results preserved.');
        } catch (error) {
            clearPreview();
            put('mgmt-message', error.message);
        } finally {
            managementBusy = false;
            renderManagementButtons();
            poll();
        }
    }
    bind('mgmt-refresh', 'click', refreshManagement);
    bind('mgmt-search-button', 'click', refreshManagement);
    bind('mgmt-search', 'keydown', e => { if (e.key === 'Enter') { e.preventDefault(); refreshManagement(); } });
    bind('mgmt-search-clear', 'click', () => { $('mgmt-search').value = ''; refreshManagement(); });
    bind('mgmt-preview-close', 'click', () => { if (!managementBusy) clearPreview(); });
    bind('mgmt-preview', 'cancel', e => { e.preventDefault(); if (!managementBusy) clearPreview(); });
    bind('mgmt-delete-temp', 'click', () => deleteJob('TEMPORARY_FILES'));
    bind('mgmt-delete-job', 'click', () => deleteJob('JOB_AND_TEMPORARY_FILES'));

    // Refresh selection controls immediately when the shared map changes,
    // without replacing the existing explorer's selection rendering.
    const originalRedrawSelection = redrawSelection;
    redrawSelection = function () { originalRedrawSelection(); refreshExecutionControls(); };
    setInterval(() => {
        if (visible('execution')) { refreshExecutionControls(); refreshExecution(); }
    }, 3000);
    refreshExecutionControls();
    if (visible('execution')) refreshExecution();
    if (visible('results')) { loadResultJobs().catch(e => put('res-browse-message', e.message)); loadDailyResults(); browseResults(); }
    if (visible('management')) refreshManagement();
});
