using System;
using System.IO;

namespace Xbim.IO.Persistence
{
    /// <summary>
    /// Recognises SQLite database files from their first bytes, whatever their extension
    /// </summary>
    internal static class SqliteFileSignature
    {
        /// <summary>
        /// Every SQLite database file starts with these 16 bytes: the text "SQLite format 3" and a zero byte
        /// </summary>
        private static readonly byte[] Signature =
        {
            0x53, 0x51, 0x4C, 0x69, 0x74, 0x65, 0x20, 0x66, 0x6F, 0x72, 0x6D, 0x61, 0x74, 0x20, 0x33, 0x00
        };

        /// <summary>
        /// True if the data begins with the SQLite signature
        /// </summary>
        internal static bool IsSqlite(byte[] data)
        {
            if (data == null || data.Length < Signature.Length)
                return false;
            for (var i = 0; i < Signature.Length; i++)
                if (data[i] != Signature[i])
                    return false;
            return true;
        }

        /// <summary>
        /// True if the file exists and begins with the SQLite signature. Files that can't be read return false,
        /// so that the caller reports its own error for them.
        /// </summary>
        internal static bool IsSqliteFile(string path)
        {
            if (string.IsNullOrWhiteSpace(path))
                return false;
            try
            {
                if (!File.Exists(path))
                    return false;
                using (var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
                {
                    var buffer = new byte[Signature.Length];
                    var read = 0;
                    while (read < buffer.Length)
                    {
                        var n = stream.Read(buffer, read, buffer.Length - read);
                        if (n == 0)
                            return false;
                        read += n;
                    }
                    for (var i = 0; i < Signature.Length; i++)
                        if (buffer[i] != Signature[i])
                            return false;
                    return true;
                }
            }
            catch (Exception)
            {
                return false;
            }
        }
    }
}
