-- Актуальность — последнее наблюдение в пределах 30 суток, не статус вакансии.
select source, vacancy_id, ingested_at
from {{ ref('gold_vacancies_latest') }}
where ingested_at < now() - interval 30 day
   or ingested_at > now()
