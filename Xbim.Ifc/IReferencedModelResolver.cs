namespace Xbim.Ifc
{
    /// <summary>
    /// Finds the content of a model that is referenced by a federation.
    /// </summary>
    /// <remarks>Register an implementation as a service to replace the default <see cref="FileReferencedModelResolver"/>.
    /// Implementations decide how to interpret the reference, using any of the properties of its
    /// <see cref="ModelReference.DocumentInformation"/> and of the document references linked to it.</remarks>
    public interface IReferencedModelResolver
    {
        /// <summary>
        /// Resolves a reference to the content that should be opened
        /// </summary>
        /// <param name="reference">The reference to resolve</param>
        /// <returns>The resolved content, or null if the referenced model cannot be found</returns>
        ResolvedModelReference Resolve(ModelReference reference);
    }
}
