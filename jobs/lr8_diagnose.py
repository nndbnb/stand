"""Сверка сохранённого replay с raw по окнам без повторной публикации Kafka."""
import argparse
import json
from collections import defaultdict
from datetime import date, datetime, timedelta

import lr8


def analyze(rows, actual, day, window_seconds, watermark_seconds):
    """Prefix maximum is a watermark bound, not the observed periodic watermark."""
    expected = defaultdict(lambda: [0, 0, 0])
    candidates = defaultdict(lambda: [0, 0, 0])
    examples = defaultdict(list)
    maximum = None
    keys = set()
    total = invalid = filtered = repeated = 0
    for row in rows:
        try:
            moment = lr8.stamp(row['event_time'])
            if moment.date() != day:
                continue
            total += 1
            millis = int(moment.timestamp() * 1000)
            prior_maximum = maximum
            maximum = millis if maximum is None else max(maximum, millis)
            if not row.get('event_key') or not row.get('SECID') or row.get('BOARDID') != 'TQBR' \
                    or row.get('source') != 'moex' \
                    or all(row.get(k) is None for k in ('LAST', 'BID', 'OFFER', 'QTY', 'VALUE')):
                filtered += 1
                continue
            qty = int(row.get('QTY') or 0)
        except (ValueError, KeyError, TypeError, OverflowError):
            invalid += 1
            continue
        repeated += row['event_key'] in keys
        keys.add(row['event_key'])
        start_ms = millis // (window_seconds * 1000) * window_seconds * 1000
        start = datetime.fromtimestamp(start_ms / 1000, lr8.UTC).strftime('%Y-%m-%d %H:%M:%S')
        key = (start, row['SECID'])
        values = expected[key]
        values[0] += 1
        values[1] = 1
        values[2] += qty
        # Flink closes this window at end - 1 ms. Emission runs periodically,
        # so a matching bound alone cannot prove that a particular row was dropped.
        bound = None if prior_maximum is None else prior_maximum - watermark_seconds * 1000 - 1
        if bound is not None and start_ms + window_seconds * 1000 - 1 <= bound:
            values = candidates[key]
            values[0] += 1
            values[1] = 1
            values[2] += qty
            if len(examples[key]) < 3:
                examples[key].append({'event_key': row['event_key'], 'event_time': row['event_time'],
                    'received_at': row.get('received_at'), 'qty': qty,
                    'prior_max_event_time': datetime.fromtimestamp(prior_maximum / 1000, lr8.UTC).isoformat(),
                    'behind_prior_max_seconds': (prior_maximum - millis) / 1000})
    lr8.assert_unique(actual)
    observed = {(r['start'], r['SECID']): [int(r[k]) for k in ('events', 'entities', 'qty_sum')]
                for r in actual if r['start'][:10] == str(day)}
    differences = []
    hours = defaultdict(lambda: {'events_deficit': 0, 'qty_deficit': 0, 'different_windows': 0})
    for key in sorted(expected.keys() | observed.keys()):
        raw, rt = expected.get(key, [0, 0, 0]), observed.get(key, [0, 0, 0])
        if raw == rt:
            continue
        suspect = candidates.get(key, [0, 0, 0])
        deficit = [raw[0] - rt[0], raw[2] - rt[2]]
        differences.append({'window_start': key[0], 'SECID': key[1], 'raw': raw, 'stream': rt,
            'events_deficit': deficit[0], 'qty_deficit': deficit[1],
            'possible_late_events': suspect[0], 'possible_late_qty': suspect[2],
            'candidate_totals_match_deficit': deficit == [suspect[0], suspect[2]],
            'examples': examples.get(key, [])})
        hour = hours[key[0][:13]]
        hour['events_deficit'] += deficit[0]
        hour['qty_deficit'] += deficit[1]
        hour['different_windows'] += 1
    return {'day': str(day), 'raw_events': total, 'invalid': invalid, 'filtered': filtered,
        'repeated_valid_keys': repeated, 'raw_valid_events': sum(v[0] for v in expected.values()),
        'stream_events': sum(v[0] for v in observed.values()), 'different_windows': len(differences),
        'hours': dict(hours),
        'candidate_totals_match_all_deficits': bool(differences) and all(
            r['candidate_totals_match_deficit'] for r in differences),
        'window_seconds': window_seconds, 'watermark_seconds': watermark_seconds,
        'limitation': 'Кандидаты вычислены по максимуму ранее отправленного event_time. '
            'Фактический watermark испускается периодически; совпадение кандидатов и дефицита '
            'поддерживает объяснение lateness, но не является журналом отброшенных событий Flink.',
        'differences': differences}


def diagnose(day):
    case = lr8.read('replay_case')
    replay = lr8.read('replay_result')
    config = case['config']
    if replay['day'] != str(day) or replay['name'] != case['name'] or replay['table'] != config['table']:
        raise ValueError('Дата или таблица не совпадает с завершённым replay_result.json')
    if sum(replay['committed_offsets']) < replay['minimum_consumed']:
        raise ValueError('Нет подтверждения полного чтения Kafka')
    actual = lr8.table_rows(config['table'])
    def rows():
        for received_day in (day, day + timedelta(days=1)):
            yield from lr8.raw_events(received_day)
    result = analyze(rows(), actual, day, config['window_seconds'], config['watermark_seconds'])
    result.update({'table': config['table'], 'topic': config['topic'],
                   'replay_sent': replay['sent'], 'replay_input_count_matches': result['raw_events'] == replay['sent']})
    lr8.save('replay_diagnosis_' + str(day), result)
    summary = {k: v for k, v in result.items() if k != 'differences'}
    summary['examples'] = [example for r in result['differences'] for example in r['examples']][:5]
    notes = lr8.ROOT / 'NOTES.md'
    text = notes.read_text()
    if '<!-- lr8-replay-diagnosis -->' not in text:
        notes.write_text(text + '\n\n## ЛР8. Диагностика расхождений replay\n'
                         '<!-- lr8-replay-diagnosis -->\n<!-- /lr8-replay-diagnosis -->\n')
    lr8.update_notes('replay-diagnosis', json.dumps(summary, ensure_ascii=False, indent=2))
    summary['report'] = 'data/lr8/replay_diagnosis_' + str(day) + '.json'
    return summary


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('day', type=date.fromisoformat)
    args = parser.parse_args()
    try:
        print(json.dumps(diagnose(args.day), ensure_ascii=False, indent=2))
    except Exception as exc:
        raise SystemExit('ERROR: ' + lr8.redact(str(exc))) from None
