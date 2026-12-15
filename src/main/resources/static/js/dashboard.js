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
    text('active-jobs-count', active.length + ' active');
    const list = $('active-jobs-list');
    for (const child of [...list.children]) if (!active.some(job => job.key === child.dataset.activeKey)) child.remove();
    if (!active.length) { if (!list.children.length) { const p = document.createElement('p'); p.className = 'small muted'; p.textContent = 'No active operations.'; list.append(p); } }
    for (const job of active) {
        let host = [...list.children].find(child => child.dataset.activeKey === job.key);
        if (!host) { host = document.createElement('div'); host.dataset.activeKey = job.key; list.append(host); }
        renderJobCard(host, job);
        // Keep live byte progress visible in Active jobs even when the initialization panel is closed.
        if (job.key === 'administrative-boundaries') {
            let stageHost = host.querySelector('.active-administrative-stage');
            if (!stageHost) { stageHost = document.createElement('div'); stageHost.className = 'active-administrative-stage stage-progress'; host.append(stageHost); }
            const stage = ['nutsDownload', 'nutsExtraction', 'elstatDownload', 'elstatExtraction', 'ukCountriesDownload', 'ukCountriesExtraction', 'ukCountiesDownload', 'ukCountiesExtraction', 'ukCountriesImport', 'ukCountiesImport', 'nutsImport', 'administrativeHierarchy', 'elstatImport', 'ukAdministrativeStorage']
                .map(key => stages?.[key]).find(p => p?.status === 'RUNNING');
            renderStage(stageHost, stage);
        }
    }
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
    generation: 0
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
    if (state.panel !== 'logs' || document.hidden || diagnosticLogs.request) {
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

function bindDiagnosticLogs() {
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
