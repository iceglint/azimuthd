"""Compose surface identity sources and runtime session defaults."""
import json

from azimuthd.core.edge.ports.contracts import Target, CortexError
from azimuthd.core.policy.routes import routes as _policy


def __getattr__(name):
    return getattr(_policy, name)


class RouteBindings:
    """Compose platform-owned identity sources without importing their code."""
    def __init__(self,core,route_table,*,sources=None):
        self.core,self.routes,self.sources=core,route_table,sources or {}
    def resolve(self,target):
        source=self.sources.get(target.platform)
        return source.resolve(target) if source else None
    def refresh_turn_policy(self,session):
        refresh=getattr(self.sources.get(session.target.platform), 'refresh_turn_policy', None)
        updated = refresh(session) if refresh else session
        from azimuthd.core.cognition.state.member_cognitive import bind_route, state_for
        host = getattr(self.core, 'plugin_config', {})
        if self.routes and (state_for(host) or '_cognitive_member_state' in updated.config
                            or '_cognitive_memory_policy_bound' in updated.config
                            or 'native_memory_policy' in host or 'native_memory_policy' in
                               (self.routes.declared_route(updated.target.platform, updated.target.channel) or {})):
            from dataclasses import replace
            from azimuthd.core.custody.inbox.surface_ledger import default_input_mode
            config = dict(updated.config)
            from azimuthd.core.policy.routes.route_view import require_enabled_route as route
            try:
                current = route(self.routes, updated.target)
            except PermissionError:
                current = {}
            bind_route(config, host, current, updated.target, self.routes)
            if config != updated.config:
                updated = replace(updated, config=config)
                self.core.put_session(updated, default_mode=default_input_mode(self.core, updated.session_id))
        return updated
    def template(self,target):
        source=self.sources.get(target.platform)
        factory=getattr(source,'template',None)
        return factory(target) if factory else self.resolve(target)
    def transfer_thread(self, target):
        factory = getattr(self.sources.get(target.platform), 'transfer_thread', None)
        return factory(target) if factory else None
    def spawn_session(self,base,target,model=None):
        source=self.sources.get(target.platform)
        factory=getattr(source,'spawn_session',None)
        if factory:return factory(base,target,model)
        from azimuthd.core.runtime.sessions.sessions import derive_session
        return derive_session(self.core,base,target,model,reuse_target=True)
    def spawn_lead_session(self,base,target,model=None):
        return self.sources[target.platform].spawn_lead_session(base,target,model)
    def catalog(self,query=''):
        rows=[];seen=set()
        for source in self.sources.values():
            for item in source.catalog(query):
                key=json.dumps(item['target'],sort_keys=True)
                if key not in seen:seen.add(key);rows.append(item)
        return rows
    def by_id(self,session_id):
        for source in self.sources.values():
            value=source.by_id(session_id)
            if value:return value
        return None
    def close(self):
        for source in self.sources.values():source.close()
class StoredBindings:
    def __init__(self,store,*,spawn=None):self.store,self.spawn=store,spawn
    def __call__(self,platform,channel,thread):
        exact=self.store.sessions_at(Target(platform,channel,thread))
        if len(exact)==1:return exact[0]
        roots=self.store.sessions_at(Target(platform,channel)) if thread is not None else exact
        if len(roots)!=1:raise CortexError('session_route_not_unique',f'{platform}:{channel}:{thread}',category='routing')
        base=roots[0]
        from azimuthd.core.edge.ports.platform_registry import supports
        if not thread or (not supports(platform, 'native_thread_scope') and base.config.get('session_scope','channel')=='channel'):return base
        # Slack has native thread identity; a legacy channel scope must not
        # funnel a newly admitted topic into the channel conversation.
        return self.spawn_session(base,Target(platform,channel,thread))

    def resolve(self,target):return self(target.platform,target.channel,target.thread)

    def spawn_session(self,base,target,model=None):
        if self.spawn:return self.spawn(base,target,model)
        from azimuthd.core.runtime.sessions.sessions import derive_session
        return derive_session(self.store,base,target,model,session_id=base.session_id+':thread:'+str(target.thread),reuse_target=True)
