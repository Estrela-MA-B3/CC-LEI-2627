from readerwriterlock import rwlock

class Lock:
    def __init__(self):
        self.lock = rwlock.RWLockWrite()

    @property
    def read(self):
        return self.lock.gen_rlock()

    @property
    def write(self):
        return self.lock.gen_wlock()
