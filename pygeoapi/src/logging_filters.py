import logging


class ExpectedClientErrorFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if record.name == 'pygeoapi.api' and record.getMessage() in (
            'identifier not found',
            'bbox should be either 4 values (minx,miny,maxx,maxy) or '
            '6 values (minx,miny,minz,maxx,maxy,maxz)',
        ):
            record.exc_info = None
            record.exc_text = None
        return True
