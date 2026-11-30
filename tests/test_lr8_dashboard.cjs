const assert = require('node:assert/strict');
const {main} = require('../jobs/lr8_dashboard.cjs');

async function test() {
    let dashboard = {revId: 'rev1', links: {old: 'chart-old'}, data: {
        settings: {hideTabs: true, autoupdateInterval: null},
        tabs: [{id: 'main', items: [{id: 'old-item'}], layout: [{i: 'old-item', x: 0, y: 0, w: 36, h: 14}]}],
    }};
    let chart;
    async function mock(url, options) {
        const path = new URL(url).pathname;
        const body = options.body ? JSON.parse(options.body) : null;
        let value;
        if (path === '/signin') {
            return {ok: true, headers: {getSetCookie: () => ['session=' +
                encodeURIComponent(JSON.stringify({accessToken: 'test-token'}))]}};
        }
        if (path.endsWith('/typed_query')) value = {data: {rows: [[1]]}};
        else if (path.endsWith('/entries') && options.method === 'GET') {
            value = {entries: chart ? [{entryId: 'rt-chart', scope: 'widget', name: chart.name}] : []};
        } else if (path === '/v1/entries') {
            chart = body;
            value = {entryId: 'rt-chart'};
        } else if (path === '/v1/entries/rt-chart') {
            // Match the real US API: a publish with revId ignores new data.
            if (body && !body.revId) chart = {...chart, ...body};
            value = {...chart, revId: 'chart-rev'};
        } else if (path === '/v1/entries/dash') {
            if (body && !body.revId) {
                dashboard = {...dashboard, ...body, revId: 'rev2'};
            }
            value = structuredClone(dashboard);
        } else throw new Error('Unexpected request ' + url);
        return {ok: true, json: async () => value};
    }
    const input = {adminPassword: 'pass', existing: {workbookId: 'book', connectionId: 'connection', dashboardId: 'dash'},
        template: {visualization: {placeholders: [{id: 'x'}, {id: 'y'}]}}};
    await main(input, mock);
    await main(input, mock);
    assert.equal(dashboard.data.tabs[0].items.length, 2);
    assert.equal(dashboard.data.tabs[0].items[0].id, 'old-item');
    assert.equal(dashboard.links.old, 'chart-old');
    assert.equal(dashboard.data.settings.hideTabs, true);
    assert.equal(dashboard.data.settings.autoupdateInterval, 60);
    console.log('DataLens update preserved existing items and was idempotent');
}

test().catch(error => {console.error(error); process.exitCode = 1;});
