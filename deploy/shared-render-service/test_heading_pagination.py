from test_markdown import live_service, post, manifest
import pytest


@pytest.mark.parametrize('headings', ['## 后续说明', '## 后续说明\n\n### 细节'])
@pytest.mark.parametrize('length', [300, 1000])
def test_heading_follows_real_page_break(live_service, headings, length):
    client, _, _ = live_service
    text = '前置正文' * 250 + '\n\n' + headings + '\n\n'
    text += '$x^2+1$ ' + '后续正文' * length + ' $y^2+1$。'
    result = manifest(post(client, text))
    proof = result['evidence']
    assert result['page_count'] >= 2
    assert proof['orphan_headings_checked'] and proof['text_preserved']
    assert proof['math_preserved'] and proof['math_count'] == 2


def test_heading_before_paginated_table(live_service):
    client, _, _ = live_service
    text = '前置正文' * 350 + '\n\n## 数据表\n\n| 参数 | 值 |\n|---|---|\n'
    text += '\n'.join(f'| $x_{{{i}}}$ | {i} |' for i in range(45))
    result = manifest(post(client, text))
    assert result['evidence']['math_count'] == 45
    assert result['evidence']['orphan_headings_checked'] and result['evidence']['text_preserved']
