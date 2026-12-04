class DemonException(Exception):
    pass


class DemonPriceListFormatError(DemonException):
    """The price list workbook has no recognisable sheet or lacks a required column."""


class DemonFitmentFormatError(DemonException):
    """The fitment workbook lacks a required column."""


class DemonStockFormatError(DemonException):
    """The stock file layout is not one we recognise. Callers leave stock unchanged (fail closed)."""


class DemonFileStoreError(DemonException):
    """File store failure: bad name, unsafe path, or a transport error."""


class DemonSFTPConnectionError(DemonFileStoreError):
    pass
