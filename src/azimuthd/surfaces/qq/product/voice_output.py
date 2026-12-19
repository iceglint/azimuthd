"""Semantic audio delivery through the existing bounded Gateway voice wire.

The SHA256 is required and consumed by ControllerImageStore.complete at the
Gateway; no digest is persisted in Cortex or used as a code/handoff identity.
"""
import asyncio
import base64
import hashlib
from pathlib import Path
import secrets
import sqlite3
import time
from azimuthd.core.edge.ports.contracts import CortexError
from azimuthd.surfaces.qq.gateway.protocol.voice_delivery import snapshot, normalize
from azimuthd.surfaces.qq.gateway.outbound_rejection import GroupSendTemporarilyRejected, group_membership_rejected, group_send_temporarily_rejected


async def send(provider,target,part,key,receipt,checkpoint):
    options=provider.options(part)
    path=Path(part.path).resolve(strict=True)
    data,_=await asyncio.to_thread(snapshot,path.parent,path.name)
    audio,duration=await asyncio.to_thread(normalize,data,path.parent)
    identity={'task_id':str(options.get('task_id') or key),
              'source_message_id':str(options.get('source_message_id') or key),
              'upload_id':secrets.token_hex(16)}
    destination={'group_id':int(target.channel),'sender_id':str(options.get('sender_id') or 'cortex')}
    async def post(action,payload):
        try:
            from azimuthd.core.edge.ports.managed_transport import before_write
            before_write()
            response=await provider.qq._request('POST','/api/controller-bridge/voice/'+action,json=payload,timeout=30)
        except Exception as exc:
            import httpx
            if action!='send' or not isinstance(exc,httpx.HTTPStatusError):raise
            response=exc.response.json()
        if action!='send' and response.get('status')!='ok':
            raise CortexError('qq_voice_'+action+'_rejected',category='delivery',retryable=True)
        return response
    sending=False
    try:
        async with asyncio.timeout(180):
            result=await post('init',{**identity,**destination,'file_size':len(audio),'sha256':hashlib.sha256(audio).hexdigest()})
            if result.get('upload_id')!=identity['upload_id']:raise ValueError('voice upload identity mismatch')
            for index,offset in enumerate(range(0,len(audio),4608)):
                result=await post('chunk',{**identity,'chunk_index':index,'chunk_data':base64.b64encode(audio[offset:offset+4608]).decode()})
                if result.get('next_index')!=index+1:raise ValueError('voice chunk not acknowledged')
            await post('complete',identity)
            before_wire=receipt
            receipt={**receipt,'kind':'audio','sent_at':time.time(),'duration_seconds':duration}
            checkpoint(receipt);sending=True
            result=await post('send',{**identity,**destination})
            if result.get('outcome') in ('not_sent', 'unknown') and group_send_temporarily_rejected(result):
                sending=False
                checkpoint(before_wire)
                raise GroupSendTemporarilyRejected(str(result))
            if result.get('outcome')=='rejected' or group_membership_rejected(result):
                sending=False
                raise CortexError('qq_voice_send_rejected',category='delivery')
            if result.get('outcome')!='confirmed' or result.get('target')!={'type':'group','id':int(target.channel)} or not result.get('message_id'):
                raise CortexError('qq_voice_not_confirmed',category='delivery',retryable=True,uncertain=sending)
            receipt={**receipt,'message_id':str(result['message_id'])};checkpoint(receipt)
            try:
                confirmed=await provider.inspect(target,part,key,receipt)
            except CortexError:
                # Gateway already confirmed the platform write. A lagging or
                # unsupported secondary history lookup must not downgrade that
                # confirmed write into a retryable uncertain delivery.
                confirmed=None
            return confirmed or {
                **receipt,'confirmed':True,'status':'confirmed','history_recorded':False,
            }
    except CortexError as exc:
        if sending and not exc.uncertain:raise CortexError(exc.code,exc.detail,category='delivery',retryable=True,uncertain=True) from exc
        raise
    except sqlite3.OperationalError:
        raise
    except Exception as exc:
        raise CortexError('qq_voice_transport_failed',str(exc),category='delivery',retryable=True,uncertain=sending) from exc
    finally:
        try:await post('abort',identity)
        except Exception:pass
