select skill, vacancies_count
from {{ ref('gold_skills_top') }}
where trim(skill) = '' or vacancies_count = 0
