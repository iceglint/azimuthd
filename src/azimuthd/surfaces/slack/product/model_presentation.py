def shorthand_note(aliases):
    return '；简写：' + ' / '.join('`' + alias + '`' for alias in aliases) if aliases else ''


def model_not_found(requested, matches, notes):
    if matches:
        return '\n'.join(['未修改设置：简写 `' + requested + '` 有多个匹配，请补全：',
                          *['- `' + name + '`' for name in matches], *notes])
    return '\n'.join(['未修改设置：未在当前可读取的目录中找到该模型。请用 `!m list` 查看完整 ID 和简写。', *notes])
