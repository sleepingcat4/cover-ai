import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, MagicMock
from cover_ai import events,audio_candidates,make_payload,FlowClient,GenerationFailed

class ClientTests(unittest.TestCase):
    def test_sse_error_not_success(self):
        client=FlowClient();client.session=MagicMock()
        client.session.post.return_value.json.return_value={'job_id':'abc'}
        response=Mock();response.headers={'Content-Type':'text/event-stream'}
        response.iter_lines.return_value=iter([b'event: error',b'data: {"type":"tool_call_failure","message":"Error while streaming parts"}',b''])
        client.session.get.return_value.__enter__.return_value=response
        with tempfile.TemporaryDirectory() as d:
            with self.assertRaises(GenerationFailed):
                client.generate(make_payload({'title':'test','lyrics':'test','sound_prompt':'folk'},'conversation'),Path(d))
            state=json.loads((Path(d)/'state.json').read_text());self.assertEqual(state['status'],'failed');self.assertEqual(state['job_id'],'abc')
        self.assertEqual(client.session.post.call_count,1)
    def test_sse_multiline(self):
        parsed=list(events(['id: 1','event: message','data: {"a":','data: 2}','','event: error','data: {"message":"failed"}']))
        self.assertEqual(parsed[0],('message','1',{'a':2}));self.assertEqual(parsed[1][0],'error')
    def test_payload_has_no_existing_player_song(self):
        payload=make_payload({'title':'test','lyrics':'Привет','sound_prompt':'folk'},'session')
        self.assertIsNone(payload['client_context']['current_song_id']);self.assertEqual(payload['client_context']['song_queue'],[])
        lyric_id=payload['part']['args']['lyrics_id'];self.assertEqual(payload['client_context']['lyrics_id_map'][lyric_id],'Привет')
    def test_only_explicit_audio_urls(self):
        self.assertEqual(audio_candidates({'url':'https://example.com/image.jpg','nested':{'audio_url':'https://example.com/test.m4a'}}),['https://example.com/test.m4a'])
if __name__=='__main__':unittest.main()

class APIMartTests(unittest.TestCase):
    def test_documented_task_response(self):
        from apimart_generate import task_id_from
        self.assertEqual(task_id_from({'data':[{'task_id':'task_123'}]}),'task_123')
        with self.assertRaises(ValueError):
            task_id_from({'data':{'id':'wrong-shape'}})
