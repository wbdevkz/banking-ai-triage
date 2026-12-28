import json
import unittest
from unittest.mock import patch, MagicMock
from agent import investigate, run, HOLD, POLICIES


class Triage(unittest.TestCase):
    def test_retrieval(self):
        for signal, source in [('TIMEOUT','P02@3'),('DUPLICATE_CAPTURE','P01@2'),('DISPUTE','P03@1')]:
            self.assertEqual(source, investigate(signal)['citation'])

    def test_unknown_and_ambiguous_never_invoke_model(self):
        self.assertEqual(HOLD, investigate('UNKNOWN', self.fail))
        self.assertEqual(HOLD, investigate('DISPUTE', self.fail, POLICIES * 2))

    def test_allowlisted_context(self):
        def model(prompt):
            self.assertNotIn('Restricted',prompt)
            return '{"citation":"P02@3","summary":"Check status."}'
        self.assertEqual('unverified_draft',investigate('TIMEOUT', model)['status'])

    def test_fabricated_citation_and_tool_calls(self):
        for reply in ['invalid','{"citation":"P02@1","summary":"Check."}',
                      '{"citation":"P02@3","summary":"Check.","tool":"send"}']:
            self.assertEqual(HOLD, investigate('TIMEOUT', lambda p:reply))

    @patch('agent.urlopen')
    def test_case_changes_during_generation(self, get):
        key = '00000000-0000-0000-0000-000000000001'
        first = MagicMock()
        first.__enter__.return_value.read.return_value = json.dumps(dict(id=key,signal='TIMEOUT'))
        get.side_effect = [first, OSError()]
        self.assertEqual(HOLD,run(key,8097))
