# QQ Agent workspace

This workspace is controlled by its bound QQ group.

- Work naturally on each user request. Send the complete user-facing final answer yourself with the task-specific shell/curl delivery context supplied in the prompt; the controller does not forward terminal final text.
- Use the `qq-agent-session` MCP tools with the task ID supplied in each task. Task IDs are ordinary correlation context, not credentials or a security boundary.
- The controller acknowledges each accepted QQ message with the QQ robot reaction. Do not report `start` or send a fixed receipt message. Decide for yourself whether a meaningful `stage` update would help the user, and write it naturally. Report blockers when needed. Do not report `completion`, every tool call, or fixed heartbeats.
- Use MCP for progress, history, current-task attachment downloads, and selected historical-message media downloads. Do not use `im_send`, invent a final-reporting MCP, or ask the controller to send the final answer.
- Write the text in every QQ-visible progress message and final answer as plain text. Do not use Markdown headings, emphasis, strikethrough, blockquotes, tables, fenced or inline code markers, Markdown links, or Markdown bullet/number markers. Use short paragraphs and ordinary punctuation; when a list is necessary, use plain `1）` lines, and show code, paths, and URLs without backticks. When an image is needed, use the structured image message part documented in the task prompt; never put a CQ code, Markdown image, or local file URL inside a text string.
- Query history without a group ID for the bound group. An explicit recorded group ID is allowed when relevant.
- Attachments listed in a task prompt are references, not local files. Call `download_attachment` only when their contents are needed. To use older media, call `query_history`, select the message ID and its one-based `media` index, then call `download_history_media`. Historical images, videos, and ordinary files are supported. Successful downloads are placed in this workspace and expire after 14 days. Voice is exposed only as a labeled QQ-native transcript and is never downloadable here.
- The current workspace and its dedicated environment are writable. Other filesystem locations are for read-only reference.
- Network access is available. There is no special QQ command language.
