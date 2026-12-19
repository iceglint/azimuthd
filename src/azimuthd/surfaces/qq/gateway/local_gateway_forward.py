"""Narrow OneBot forward transport; no bridge URL/path or arbitrary actions."""
import base64
import binascii

from azimuthd.surfaces.qq.gateway.local_gateway_media import GatewayError


async def call_forward(bridge, action, body, gid, media_limit):
    from azimuthd.surfaces.qq.product.forward_recovery import _forward_id_from_row
    from azimuthd.surfaces.qq.gateway.local_gateway import identifier

    def owned(row):
        if not isinstance(row, dict) or str(row.get('group_id')) != gid:
            raise GatewayError(404, 'forward_source_not_found')
        return row

    wire = checked(action, body, gid, media_limit)
    if action == 'get_forward_msg':
        mid = int(identifier(body.get('source_message_id'), signed=True))
        row = owned(await bridge.call('get_msg', {'message_id': mid}))
        if str(_forward_id_from_row(row)) != str(wire['id']):
            raise GatewayError(404, 'forward_source_not_found')
    elif action == 'send_group_forward_msg':
        references = set()
        for node in wire['messages']:
            data = node['data']
            if 'id' in data:
                references.add(data['id'])
            references.update(seg['data']['id'] for seg in data.get('content', []) if seg['type'] == 'reply')
        for mid in references:
            owned(await bridge.call('get_msg', {'message_id': int(mid)}))
    result = await bridge.call(action, wire)
    if action == 'get_msg':
        return owned(result)
    if action == 'get_forward_msg' and result is None:
        raise GatewayError(404, 'forward_source_not_found')
    return result


def checked(action, body, gid, media_limit):
    from azimuthd.surfaces.qq.gateway.local_gateway import identifier
    if action == 'get_login_info':
        return {}
    if action == 'get_msg':
        return {'message_id': int(identifier(body.get('message_id'), signed=True))}
    if action == 'get_forward_msg':
        value = body.get('id') or body.get('message_id')
        if not isinstance(value, (str, int)) or not str(value) or len(str(value)) > 512:
            raise GatewayError(422, 'invalid_forward_id')
        return {'id': value}
    if action == 'get_group_msg_history':
        return {'group_id': int(gid), 'count': 100}
    if action != 'send_group_forward_msg':
        raise GatewayError(404, 'forward_action_unavailable')
    nodes = body.get('messages')
    if not isinstance(nodes, list) or not nodes:
        raise GatewayError(422, 'invalid_forward_nodes')
    validated, size = [], 0
    for item in nodes:
        data = item.get('data') if isinstance(item, dict) and item.get('type') == 'node' else None
        if not isinstance(data, dict):
            raise GatewayError(422, 'invalid_forward_node')
        if 'id' in data and 'content' not in data:
            validated.append({'type': 'node', 'data': {'id': identifier(data['id'], signed=True)}})
            continue
        content = data.get('content')
        if not isinstance(content, list) or not content:
            raise GatewayError(422, 'invalid_forward_content')
        safe = []
        for segment in content:
            piece = segment.get('data') if isinstance(segment, dict) else None
            if not isinstance(piece, dict):
                raise GatewayError(422, 'invalid_forward_segment')
            kind = segment.get('type')
            if kind == 'text' and isinstance(piece.get('text'), str):
                piece = {'text': piece['text']}
            elif kind == 'reply':
                piece = {'id': identifier(piece.get('id'), signed=True)}
            elif kind == 'image' and isinstance(piece.get('file'), str) and piece['file'].startswith('base64://'):
                try:
                    size += len(base64.b64decode(piece['file'][9:], validate=True))
                except (ValueError, binascii.Error):
                    raise GatewayError(422, 'invalid_forward_image') from None
                if size > media_limit:
                    raise GatewayError(413, 'media_too_large')
                piece = {'file': piece['file']}
            else:
                raise GatewayError(422, 'invalid_forward_segment')
            safe.append({'type': kind, 'data': piece})
        validated.append({'type': 'node', 'data': {'user_id': identifier(data.get('user_id')),
                                                   'nickname': str(data.get('nickname') or ''),
                                                   'content': safe}})
    return {**{key: body[key] for key in ('source', 'summary', 'prompt', 'news') if key in body},
            'group_id': int(gid), 'messages': validated}
