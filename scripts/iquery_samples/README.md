# Демо-профили Impala для таблицы `iquery`

Текстовые профили запросов Apache Impala, которые `seed_demo_runs.py` загружает
в таблицу `iquery (queryid, queryprofile)` метабазы стенда. Клик по SQL-запросу
с таким `queryid` на странице `/gantt/task/` открывает граф выполнения
(`/gantt/impala/`), построенный vendored-подпакетом `plugins/gantt_plugin/impala/`.

| Файл | Query id | Происхождение |
|------|----------|---------------|
| `complex_tpcds.profile` | `a240988505b05192:4c11b10a00000000` | Derived-сэмпл проекта `query_analyzer` (`samples/derived/complex_tpcds_summary_only.profile`): реальные `Plan` + `ExecSummary` сложного TPC-DS запроса (15 фрагментов, 27 операторов, 5 join build), обёрнутые в текст профиля. Исходник — Apache Impala testdata (Apache License 2.0): `testdata/impala-profiles/query-profile-parsing-tools-expected/tpcds_1_local_run_mt_dop_12_profile/get_summary.json`. |
| `tpcds_count_group.profile` | `7040d1f43aed2f6d:25a35ee300000000` | Второй запрос (`SELECT COUNT(*) … GROUP BY`, 3 фрагмента, per-instance counters на 12 инстансах) из Apache Impala testdata (Apache License 2.0): `testdata/impala-profiles/impala_profile_log_tpcds_compute_stats.expected.txt` (Impala 5.0.0-SNAPSHOT), извлечён без изменений по границам `Query (id=…)`. |

Источник upstream-файлов: <https://github.com/apache/impala/tree/master/testdata/impala-profiles>.
Файлы используются только как демо-данные парсера/визуализатора.

Сам подпакет `plugins/gantt_plugin/impala/` скопирован из проекта `query_analyzer`
(`impala-profile-graph` 0.1.0, только стандартная библиотека Python) вместе с
`vendor/vis-network.min.js` — vis-network 9.1.9 (standalone UMD, Apache-2.0 / MIT),
без изменений; бандл инлайнится в отдаваемую HTML-страницу, внешних запросов нет.

Локальное отличие от upstream: в `template.html` тултипы узлов/рёбер передаются
в vis-network как `HTMLElement` (`titleElement()`), а не HTML-строкой — строковые
`title` vis-network 9.1.9 показывает как plain text, из-за чего в тултипах были
видны сырые теги `<b>`/`<br>`.
