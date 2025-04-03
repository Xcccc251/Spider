import re
def get_wx_from_text(text):
    wx_pattern = r'(?i)(?:wx|vx|v|微信|微)\s*[:：]\s*([a-zA-Z][a-zA-Z0-9_-]{5,19})'
    matches = re.findall(wx_pattern, text)
    if matches:
        return matches[0]
    else:
        return ""