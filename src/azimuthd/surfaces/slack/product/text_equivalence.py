"""Slack URL/emoji spelling equivalence; preserve differing business content."""
import emoji
import html
import re
import urllib.parse

def normalize(value, authored=''):
    def link(match):
        url,label=match.groups()
        if label is None or label==url or urllib.parse.unquote(url)==label:return label or url
        # Keep explicitly authored labelled destinations intact. Slack
        # also wraps bare domains (e.g. files.info) with a default URL;
        # only that address-equivalent generated label is plain text.
        if match.group(0) in authored:return match.group(0)
        if url in ('http://'+label,'https://'+label):return label
        # Slack may absorb adjacent Unicode text into a bare domain
        # and return its IDNA spelling as the generated display label.
        # Compare the entire address; only encode the hostname.
        try:
            parts=urllib.parse.urlsplit(url)
            host=parts.hostname
            if host:
                netloc=parts.netloc.replace(host,host.encode('idna').decode('ascii'),1)
                bare=parts._replace(scheme='',netloc=netloc).geturl().removeprefix('//')
                if bare==label:return url.split('://',1)[1]
        except (UnicodeError,ValueError):
            pass
        return match.group(0)
    value=re.sub(r'<(https?://[^<>|]+)(?:\|([^<>]+))?>',link,html.unescape(value))
    # Slack retrieves Unicode emoji as colon aliases. Compare their
    # Unicode meaning, retaining differences such as success/failure.
    # The round trip also unifies qualified/unqualified variants.
    value=emoji.demojize(emoji.emojize(value,language='alias'))
    return re.sub(r'\s+',' ',value).strip()
