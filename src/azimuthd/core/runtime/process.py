"""Process identity checks shared by source readers and managed hosts."""
import time
from .pool import birth

def alive(row):
    if row['state'] in ('exited','lost'):return False
    if not row['pid']:return row['state']=='starting' and time.time()-row['heartbeat']<30
    return row['birth'] is not None and birth(row['pid'])==row['birth']
