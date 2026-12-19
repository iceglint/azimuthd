"""Locate a JSON value in a byte range with a 64KB buffer, without a DOM.

Only object keys on the selected path are decoded. Full scalar values, including
multi-MB tool outputs, can be streamed unchanged from the returned byte range.
"""
import json
import re


class Reader:
    def __init__(self,f,offset,length):
        self.f=f;self.f.seek(offset);self.end=offset+length
        self.buf=b'';self.i=0;self.base=offset

    @property
    def pos(self):
        return self.base+self.i

    def fill(self):
        if self.i>=len(self.buf):
            self.base+=len(self.buf);self.i=0
            self.buf=self.f.read(min(65536,max(0,self.end-self.base)))
        return bool(self.buf)

    def peek(self):
        return self.buf[self.i] if self.fill() else None

    def advance(self,n=1):
        while n:
            if not self.fill():raise ValueError('unexpected JSON EOF')
            step=min(n,len(self.buf)-self.i);self.i+=step;n-=step

    def whitespace(self):
        while self.peek() in (32,9,10,13):self.advance()

    def string(self,capture=False):
        if self.peek()!=34:raise ValueError('expected JSON string')
        parts=[];start=self.pos;self.advance()
        while self.fill():
            m=re.search(rb'["\\]',self.buf[self.i:])
            count=m.start() if m else len(self.buf)-self.i
            if capture:parts.append(self.buf[self.i:self.i+count])
            self.advance(count)
            ch=self.peek()
            if ch==34:
                self.advance()
                return json.loads(b'"'+b''.join(parts)+b'"') if capture else (start,self.pos-start)
            if ch==92:
                if capture:parts.append(b'\\')
                self.advance();nxt=self.peek()
                if nxt is None:raise ValueError('unexpected escape EOF')
                if capture:parts.append(bytes([nxt]))
                self.advance()
        raise ValueError('unterminated JSON string')

    def skip(self):
        self.whitespace();start=self.pos;ch=self.peek()
        if ch==34:
            self.string()
        elif ch in (123,91):
            # Skip arbitrary nested objects/arrays without storing their members.
            depth=1;self.advance()
            while depth:
                if not self.fill():raise ValueError('unterminated JSON container')
                m=re.search(rb'["{}\[\]]',self.buf[self.i:])
                count=m.start() if m else len(self.buf)-self.i
                self.advance(count);ch=self.peek()
                if ch==34:self.string()
                elif ch in (123,91):depth+=1;self.advance()
                elif ch in (125,93):depth-=1;self.advance()
        else:
            while self.fill():
                m=re.search(rb'[,}\]\s]',self.buf[self.i:])
                count=m.start() if m else len(self.buf)-self.i
                self.advance(count)
                if m:break
        return start,self.pos-start

    def locate(self,path):
        self.whitespace()
        if not path:return self.skip()
        ch=self.peek();key=path[0]
        if ch==123:
            self.advance();self.whitespace()
            while self.peek()!=125:
                name=self.string(capture=True);self.whitespace()
                if self.peek()!=58:raise ValueError('expected JSON colon')
                self.advance()
                if name==key:return self.locate(path[1:])
                self.skip();self.whitespace()
                if self.peek()==44:self.advance();self.whitespace()
                elif self.peek()!=125:raise ValueError('expected object separator')
        elif ch==91:
            index=int(key);self.advance();self.whitespace();i=0
            while self.peek()!=93:
                if i==index:return self.locate(path[1:])
                self.skip();i+=1;self.whitespace()
                if self.peek()==44:self.advance();self.whitespace()
                elif self.peek()!=93:raise ValueError('expected array separator')
        raise KeyError('.'.join(path))


def locate(f,offset,length,path):
    return Reader(f,offset,length).locate(path.split('.') if path else [])


def preview(f,offset,length,cap=1600):
    f.seek(offset)
    if length<=cap*4:
        data=f.read(length)
        try:return json.loads(data)
        except ValueError:return dict(raw_json_value_preview=data.decode('utf8','replace'),source_bytes=length,note='malformed JSON fragment')
    head=f.read(cap*2);f.seek(offset+length-cap)
    tail=f.read(cap)
    return dict(raw_json_value_preview=head.decode('utf8','replace')+' … '+tail.decode('utf8','replace'),
                source_bytes=length,note='preview only; use --full to stream the complete JSON value')
