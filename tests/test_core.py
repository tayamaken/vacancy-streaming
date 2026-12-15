import unittest
from datetime import date

from streamlab.core import decide, select_vacancies, unseen_answers


class SelectionTests(unittest.TestCase):
    def test_numeric_ties_exact_dedup_before_limit(self):
        rows = [{'vacancy_id': str(i), 'name': 'Java', 'description': f'text {i}',
                 'published_at': date(2024, 1, 1)} for i in range(1, 161)]
        rows[158]['description'] = rows[159]['description']
        rows[0]['published_at'] = date(2024, 1, 2)
        selected = select_vacancies(rows)
        self.assertEqual(len(selected), 150)
        self.assertEqual([r['vacancy_id'] for r in selected[:4]], [1, 160, 158, 157])
        self.assertNotIn(159, [r['vacancy_id'] for r in selected])
        self.assertEqual(len({r['description'] for r in selected}), 150)

    def test_insufficient_data_is_not_fabricated(self):
        with self.assertRaises(ValueError):
            select_vacancies([])


class DecisionTests(unittest.TestCase):
    def test_titles_synonyms_and_inflections(self):
        cases = [('Ведущего Java-разработчика', 'lead'), ('Старший Java', 'senior'),
                 ('Миддл Java', 'middle'), ('Начинающего Java', 'junior'),
                 ('Java intern', 'junior'), ('Java', 'unknown')]
        for name, expected in cases:
            with self.subTest(name=name):
                self.assertEqual(decide(name, '')['grade'], expected)

    def test_title_precedes_mentions_of_senior_colleagues(self):
        self.assertEqual(decide('Junior Java', 'Наставничество senior разработчика')['grade'], 'junior')

    def test_formats_and_negation(self):
        cases = [('Работа в офисе, гибридный график', 'гибрид'),
                 ('Удалённая работа. Есть офис', 'удалённо'),
                 ('Дистанционного формата', 'удалённо'),
                 ('Без удалёнки, работа в офисе', 'офис'),
                 ('Удаленная работа не предусмотрена. Работа в офисе', 'офис'),
                 ('Java Spring', 'не указано')]
        for text, expected in cases:
            with self.subTest(text=text):
                self.assertEqual(decide('Java', text)['work_format'], expected)


class RecoveryTests(unittest.TestCase):
    def test_replay_after_iceberg_commit_before_kafka_commit(self):
        rows = [{'vacancy_id': 1}, {'vacancy_id': 2}, {'vacancy_id': 2}, {'vacancy_id': 3}]
        self.assertEqual(unseen_answers(rows, {1}), [{'vacancy_id': 2}, {'vacancy_id': 3}])
        self.assertEqual(unseen_answers(rows, {1, 2, 3}), [])


if __name__ == '__main__':
    unittest.main()
