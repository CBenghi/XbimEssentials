using System.Runtime.CompilerServices;

// Types moved to Xbim.IO.MemoryModel, the shared persistence core. Forwarded so that
// applications compiled against earlier versions of Xbim.IO.Esent keep working.
[assembly: TypeForwardedTo(typeof(Xbim.IO.Step21.Parser.StepForwardReference))]
[assembly: TypeForwardedTo(typeof(Xbim.IO.PersistEntityExtensions))]
[assembly: TypeForwardedTo(typeof(Xbim.IO.Esent.P21ParseAction))]
[assembly: TypeForwardedTo(typeof(Xbim.IO.Esent.P21ToIndexParser))]
[assembly: TypeForwardedTo(typeof(Xbim.IO.Parser.IndexPropertyValue))]
