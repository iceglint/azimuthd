"""Shared Part-to-transport mechanics; native policy belongs to adapters."""
from dataclasses import dataclass, replace
from pathlib import Path
from azimuthd.core.edge.ports.contracts import CortexError

def needs_markdown_image(text):
    from markdown_it import MarkdownIt
    layout={'bullet_list_open','ordered_list_open','table_open','fence',
            'code_block','heading_open','blockquote_open','html_block'}
    return any(token.type in layout for token in MarkdownIt('commonmark').enable('table').parse(text))


def artifact_directory(session):
    return session.config.get('artifact_dir') or str(Path(session.workspace)/'artifacts'/session.session_id.replace('/','_'))


def renderer_for(session, *, layout='portrait'):
    url=session.config.get('renderer_url')
    if not url:
        return None
    from azimuthd.core.capabilities.media.rendering import MarkdownRenderer
    return MarkdownRenderer(url,artifact_directory(session),layout=layout)


def project_diff(part, renderer):
    if renderer is None:
        raise CortexError('diff_renderer_unavailable', category='presentation')
    return renderer(part.text or ''.join(f.get('patch', '') for f in part.files),
                    part.source or 'native')


@dataclass(frozen=True)
class PresentationProfile:
    native_markdown:bool=False
    native_diff:bool=False
    turn_diff:bool=False
    markdown_images:bool=True
    formula_images:bool=True
    renderer:object=None
    diff_renderer:object=None

    def formulas(self,text):return ()
    def normalize(self,text,formulas):return text
    def passthrough(self,part):return False
    async def fallback(self,session,text):raise RuntimeError('no presentation fallback')

    async def parts(self,part,*,force_markdown_images=False,session=None):
        if self.passthrough(part):return (part,)
        if part.kind=='diff':
            if not self.turn_diff:return ()
            part=replace(part,text=project_diff(part, self.diff_renderer))
            if self.native_diff and not force_markdown_images:return (part,)
            part=replace(part,kind='markdown')
        if part.kind not in {'markdown','text'}:return (part,)
        formulas=self.formulas(part.text) if part.kind=='markdown' else ()
        render=force_markdown_images or (part.kind=='markdown' and
            ((self.markdown_images and needs_markdown_image(part.text)) or (self.formula_images and formulas)))
        if not render:return (part,)
        try:
            if self.renderer is None:raise CortexError('presentation_renderer_unavailable',category='presentation',retryable=True)
            result=tuple(await self.renderer(self.normalize(part.text,formulas)))
            if not result or any(p.kind!='image' for p in result):
                raise CortexError('presentation_render_invalid',category='presentation',retryable=True)
        except Exception:
            if not formulas or session is None:raise
            result=tuple(await self.fallback(session,part.text))
        return result


async def prepare_parts(session,parts,*,profile,force_markdown_images=False):
    result=[]
    for part in parts:
        result.extend(await profile.parts(part,force_markdown_images=force_markdown_images,session=session))
    return tuple(result)
