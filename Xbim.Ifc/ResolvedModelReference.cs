using System;

namespace Xbim.Ifc
{
    /// <summary>
    /// The content found for a <see cref="ModelReference"/>
    /// </summary>
    public class ResolvedModelReference
    {
        /// <summary>
        /// Creates a result for content that is available as a file
        /// </summary>
        /// <param name="path">Path of the model file</param>
        public ResolvedModelReference(string path)
        {
            if (string.IsNullOrEmpty(path))
                throw new ArgumentException("A path is required", nameof(path));
            Path = path;
        }

        /// <summary>
        /// Path of the model file
        /// </summary>
        public string Path { get; }
    }
}
