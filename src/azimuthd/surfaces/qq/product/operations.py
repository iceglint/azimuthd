"""QQ domain capabilities reached through the task-bound common HTTP API."""
import httpx
from fastapi import HTTPException
from azimuthd.core.edge.ports.contracts import CortexError

from azimuthd.im.presentation.native_quote import FORWARD_DENIED, FORWARD_OPERATIONS

FORWARD_KEY_PREFIX = 'qq:native-quote:'
FORWARD_PART_PREFIX = FORWARD_KEY_PREFIX


DOCS='''# QQ adapter operations
Use POST /v1/operation with the same current X-Azimuth-Task header.
The task/actor/group are bound by Cortex, not caller-supplied IDs.
- history views (via GET /v1/history?limit=15 (query/human_only to locate; message_id for full detail)): default turns inject [QQ_VIEW_PURE] (`members` `(qq_id, stable_name, current_name)` + `"display_name" [qq_id] message`); call `view=meta` when `msg_id`, `seq`, `ts`, `reply_to`, `mentions` or `media` metadata are needed (e.g. for `observation.finish`, `reply.finish`, or `reaction`), `view=meta-full` for full forwards and the original meta field shape, or `view=pure` to browse older chat history cleanly.
- schedules.list: {include_inactive:true} includes paused/draft and original-source references in the route's configured management scope; creator_id records the original requester.
- schedules.draft: {title,taskbook,schedule_kind:once|daily|weekly,timezone?,run_at?,local_time?,weekday?,plan_id?,origin_source?,allow_silent?,model?,harness?,provider?,reset_model?}
- schedules.activate: {plan_id,version?,origin_source?}
- schedules.state: {plan_id,action:pause|resume|cancel,origin_source?}
- pr: {operation:inspect|prepare|publish|merge|release|reconcile|resume,pr_number,...}; existing head/main/evidence/authorization conditions remain.
- personal_preferences: {operation:read|set|remove,scope:self,source_item_id?,key?,preference?,source_quote?,source_kind?:explicit_request|probed_in_task,confidence?:confirmed|provisional}; only the verified current sender's own interaction preferences in interactive semi-public groups or public groups with member context enabled; unavailable to observations and pure-private owner groups. Use source_item_id from the current cortex-input header (required if multiple messages have been consumed in the turn); a stale input cannot select another member. Writes require a verbatim quote from that message; the host binds sender and message IDs. Omitted metadata defaults to explicit_request/confirmed, or provisional for probed_in_task.
- voice.send: {audio_path,operation_id}; existing workspace WAV/MP3 becomes a QQ voice message through semantic Outbox; query the returned delivery_id until delivered.
- reaction: {message_id,emoji_id}; apply a QQ reaction to a message in the current group.
- members.search: {query,limit?,cursor?}; current bound group's real member directory, when native mentions are enabled.
- native.send: {output_id,parts:[{type:mention,user_id:"123"},{type:text,text:" hello"}],delivery:message|result,reply_to_source:false}; replaces the retired send_native_message MCP tool. Ordered real mentions remain native; Gateway verifies current membership. Reuse output_id/payload on retry. Query status_url until delivered; call native.send again with the same payload for its recorded receipt. delivery=result owns the final reply, so automatic final output will not send a duplicate.
- forward.search: {source_group_id,query?,before?,after?,cursor?,limit?}. Search literal message text in an authorized source group; before/after are exclusive Unix seconds. Returns {status,source_group_id,messages:[{message_id,timestamp,sender_id,sender_name,sender_nickname,preview,attachment_types}],next_cursor}; sender display name and nickname are empty strings when unavailable.
- forward.quote: {source_group_id,message_ids,request_key}. Current QQ group is the destination; signed original IDs (including negatives), one source per call. Requires a live authorized QQ sender. Returns {status,source_group_id,selected_message_ids,flattened,skipped,delivery_id,status_url,message_id}. Reuse request_key and payload on replay; use status_url for confirmation. Flattened/skipped entries identify outer_message_id and zero-based node_path (segment,node pairs). No re-created nodes.
- catalog: {} returns exact JSON payload schemas for history.query, attachments.download, group_files.list/download, history_media.download, history_voice.transcribe, public_pdf.download, reaction and any additional operations enabled on this binding.
- reply.finish: {message?,image_paths?,cat_image?,forward?,forward_parts?,forward_meta?,reaction?,emoji_id?,reply_to_message_id?,silent?}; optional QQ-specific final presentation, accepted output is not sent again by automatic final projection. To actively compress the final reply into a QQ merged-forward card regardless of length, pass forward:true (folds message + image_paths into one card without auto-rendering markdown to PNGs) OR pass forward_parts:[{kind:"text",text:"..."}|{kind:"image",path:"..."},...] (can be used alone for a 0-outer-message multi-node/mixed card, or alongside outer message/image_paths to keep a short outer lead-in + folded card); optional forward_meta:{source?,summary?,prompt?,news?:[...]} customizes the outer forward card title/preview lines. For an intentionally reaction-only reply (no text/images/cat_image/forward_parts), pass reaction or emoji_id (with optional reply_to_message_id) directly, or call reply.finish after a confirmed Task API reaction in this turn. For an intentionally silent completion on a user turn when no visible reply should be sent (e.g., stopping a bot-to-bot chat loop or obeying a stop-talking instruction), pass {silent:true} with no visible fields (do not output bare [[cortex:no-reply]] on a user turn without calling reply.finish).
- observation.finish: {message?,image_paths?,forward?,forward_parts?,forward_meta?,silent?,reply_to_message_id?,watch_followup?}; only current observations, yields to direct work, silence cannot include visible content. Supports the same forward/forward_parts/forward_meta merged-forward compression as reply.finish. Required content enters semantic Outbox.
Final replies are automatic. Do not call retired send_final/report_progress tools.
'''


async def forward(provider,context,session,operation,payload):
    root=getattr(provider,'root_config',{})
    scope = 'public' if session.config.get('access') == 'public' else 'private'
    base=root.get('qq_'+scope+'_url') or 'http://'+str(root.get('qq_'+scope+'_bind') or ('127.0.0.1:18186' if scope=='public' else '127.0.0.1:18185'))
    is_quote_operation = operation in FORWARD_OPERATIONS
    try:
        response=await provider.qq.client.post(base.rstrip('/')+'/internal/operations',json={
            'operation':operation,'payload':payload}, headers={'X-Azimuth-Task': context['token']}, timeout=150)
    except httpx.HTTPError as exc:
        if is_quote_operation:
            raise HTTPException(503, detail={'code': 'forward_temporarily_unavailable'}) from exc
        raise CortexError('qq_operation_failed', 'QQ adapter transport unavailable',
                          category='operation', retryable=True) from exc
    if is_quote_operation and not response.is_success:
        codes = {
            403: {FORWARD_DENIED}, 409: {'forward_request_key_conflict'},
            422: {'forward_invalid_payload', 'forward_invalid_cursor'},
            503: {'forward_temporarily_unavailable'},
        }
        try:
            code = response.json()['detail']['code']
        except (ValueError, KeyError, TypeError):
            code = None
        if code in codes.get(response.status_code, ()):
            raise HTTPException(response.status_code, detail={'code': code})
        raise HTTPException(503, detail={'code': 'forward_temporarily_unavailable'})
    try:
        result = response.json()
    except ValueError:
        result = None
    if response.is_success and result is not None:
        return result
    if (response.status_code in {401, 403, 404, 409, 422} and isinstance(result, dict)
            and isinstance(result.get('detail'), (str, dict, list))):
        raise HTTPException(response.status_code, detail=result['detail'])
    raise CortexError('qq_operation_failed', 'Unexpected QQ adapter response',
                      category='operation', retryable=response.status_code >= 500)
