/* Add one live chart to the existing LR5 dashboard through DataLens APIs. */
const fs = require('node:fs');

async function main(input, fetchImpl = fetch) {
    let authorization;
    async function call(service, path, body, method = body ? 'POST' : 'GET', extra = {}) {
        const response = await fetchImpl(`http://${service}:8080${path}`, {
            method,
            headers: {'Content-Type': 'application/json', ...extra,
                ...(authorization ? {Authorization: authorization} : {})},
            ...(body ? {body: JSON.stringify(body)} : {}), signal: AbortSignal.timeout(180000),
        });
        if (!response.ok) {
            let message = await response.text();
            for (const secret of [input.adminPassword, authorization, authorization?.slice(7)]) {
                if (secret) message = message.split(secret).join('<hidden>');
            }
            throw new Error(`${service} ${path} HTTP ${response.status}: ${message.slice(0, 1000)}`);
        }
        return response;
    }
    const request = async (...args) => (await call(...args)).json();
    const login = await call('bi-auth', '/signin', {login: 'admin', password: input.adminPassword});
    for (const cookie of login.headers.getSetCookie()) {
        try {
            const parsed = JSON.parse(decodeURIComponent(cookie.slice(cookie.indexOf('=') + 1).split(';')[0]));
            if (parsed.accessToken) authorization = 'Bearer ' + parsed.accessToken;
        } catch {}
    }
    if (!authorization) throw new Error('Не получен токен DataLens');
    const {workbookId, connectionId, dashboardId} = input.existing;
    if (!workbookId || !connectionId || !dashboardId) throw new Error('Нужны ID объектов ЛР5');
    const query = "SELECT concat(SECID,' · ',formatDateTime(window_end,'%H:%i UTC')) AS label," +
        "toFloat64(events) AS events FROM mart.events_rt " +
        "WHERE window_end=(SELECT max(window_end) FROM mart.events_rt) ORDER BY events DESC,SECID LIMIT 10";
    const checked = await request('bi-data-api', `/api/data/v1/connections/${connectionId}/typed_query`, {
        query_type: 'generic_query', query_content: {query}, parameters: [],
    }, 'POST', {'x-dl-workbookid': workbookId});
    if (!checked.data?.rows?.length) throw new Error('Пока нет закрытых окон для панели');
    const listing = await request('bi-us', `/v2/workbooks/${workbookId}/entries?pageSize=100`);
    const title = 'ЛР8 - Последнее закрытое окно MOEX';
    const entries = listing.entries || [];
    let chart = entries.find(e => e.scope === 'widget' &&
        (e.name ?? (e.displayKey ?? e.key ?? '').split('/').pop()) === title);
    const shared = structuredClone(input.template);
    shared.connection = {entryId: connectionId, type: 'clickhouse', dataExportForbidden: false};
    shared.queryValue = query;
    shared.extraSettings = {...shared.extraSettings, titleMode: 'show', title};
    for (const [axis, name, type] of [['x', 'label', 'string'], ['y', 'events', 'float']]) {
        const placeholder = shared.visualization.placeholders.find(p => p.id === axis);
        placeholder.items = [{guid: name, title: name, datasetId: 'ql-mocked-dataset', data_type: type,
            cast: type, type: 'DIMENSION', calc_mode: 'direct', inspectHidden: true, formulaHidden: true, noEdit: true}];
        placeholder.settings = {...placeholder.settings, title: 'on', titleValue: axis === 'x' ? 'Бумага · конец окна UTC' : 'Снимки'};
    }
    if (!chart) {
        chart = await request('bi-us', '/v1/entries', {scope: 'widget', type: 'd3_ql_node', name: title,
            workbookId, mode: 'publish', data: {shared: JSON.stringify(shared)}, links: {connection: connectionId}});
    } else {
        // In US, publish with revId republishes an existing revision and ignores data.
        await request('bi-us', `/v1/entries/${chart.entryId}`, {mode: 'publish',
            data: {shared: JSON.stringify(shared)}, links: {connection: connectionId}});
    }
    const savedChart = await request('bi-us', `/v1/entries/${chart.entryId}?branch=published`);
    if (JSON.parse(savedChart.data.shared).queryValue !== query) {
        throw new Error('Не подтверждён запрос опубликованного чарта ЛР8');
    }
    const previous = await request('bi-us', `/v1/entries/${dashboardId}?branch=published&includeLinks=true`);
    const data = structuredClone(previous.data);
    const tab = data.tabs[0];
    const itemId = 'lr8-live';
    if (!tab.items.some(item => item.id === itemId)) {
        const bottom = Math.max(0, ...tab.layout.map(item => item.y + item.h));
        tab.items.push({id: itemId, type: 'widget', namespace: 'default', data: {hideTitle: false,
            tabs: [{id: 'lr8-chart', title, chartId: chart.entryId, isDefault: true, params: {},
                autoHeight: false, description: 'Последнее закрытое event-time окно. Отсутствие новых окон видно по времени подписи.'}]}});
        tab.layout.push({i: itemId, x: 0, y: bottom, w: 36, h: 14});
    } else {
        tab.items.find(item => item.id === itemId).data.tabs[0].chartId = chart.entryId;
    }
    data.settings = {...data.settings, autoupdateInterval: 60};
    await request('bi-us', `/v1/entries/${dashboardId}`, {mode: 'publish',
        data, links: {...previous.links, lr8chart: chart.entryId}});
    const saved = await request('bi-us', `/v1/entries/${dashboardId}?branch=published&includeLinks=true`);
    if (saved.data.settings.autoupdateInterval !== 60 ||
        saved.data.tabs[0].items.filter(item => item.id === itemId).length !== 1) {
        throw new Error('Не подтверждены панель и интервал обновления: ' + JSON.stringify({
            interval: saved.data.settings.autoupdateInterval,
            matchingItems: saved.data.tabs[0].items.filter(item => item.id === itemId).length,
        }));
    }
    return {dashboardId, chartId: chart.entryId, autoupdateInterval: 60, query_verified: true,
        visual_review_required: true, dashboard_before: {data: previous.data, links: previous.links}};
}

module.exports = {main};
if (require.main === module || !module.parent) {
    main(JSON.parse(fs.readFileSync(0, 'utf8')))
        .then(result => process.stdout.write(JSON.stringify(result)))
        .catch(error => {process.stderr.write(error.message + '\n'); process.exitCode = 1;});
}
